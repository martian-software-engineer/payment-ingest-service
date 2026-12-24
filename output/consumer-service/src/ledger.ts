import type { Pool } from 'pg';
import type { InboundEvent } from './events';
import { duplicatesSkipped, ingestToLedger, ledgerWrites, pendingWrites } from './metrics';

export type Path = 'main' | 'retry';

export interface ApplyResult {
  applied: string[];
  duplicates: string[];
}

export interface PendingRow {
  id: string;
  event_id: string;
  account_id: string;
  seq: string;
  amount: string;
  produced_at: Date;
  age_seconds: number;
  attempts: number;
}

const NONE: ReadonlySet<string> = new Set();

export class LedgerStore {
  constructor(
    private readonly pool: Pool,
    private readonly design: string,
    private readonly hotAccount: string,
  ) {}

  /**
   * Applies one account's events in the given order, in a single transaction.
   * The inbox insert makes replays a no-op, so offsets can be committed after
   * the transaction without risking duplicates.
   */
  async applyInOrder(
    accountId: string,
    events: InboundEvent[],
    path: Path,
    clearParked = false,
    pendingIds: ReadonlySet<string> = NONE,
  ): Promise<ApplyResult> {
    const result: ApplyResult = { applied: [], duplicates: [] };
    if (events.length === 0) return result;

    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const ids = events.map((e) => e.event.event_id);
      if (clearParked) {
        await client.query('DELETE FROM parked_events WHERE event_id = ANY($1::uuid[])', [ids]);
      }

      // 1. Inbox: only events that were not processed before come back from RETURNING.
      const inbox = await client.query<{ event_id: string }>(
        `INSERT INTO inbox (event_id, account_id, seq)
         SELECT * FROM unnest($1::uuid[], $2::text[], $3::bigint[])
         ON CONFLICT (event_id) DO NOTHING
         RETURNING event_id`,
        [ids, events.map(() => accountId), events.map((e) => e.event.seq)],
      );
      const fresh = new Set(inbox.rows.map((r) => r.event_id));
      const toWrite: InboundEvent[] = [];
      for (const ev of events) {
        const id = ev.event.event_id;
        if (fresh.delete(id)) toWrite.push(ev);
        else result.duplicates.push(id);
      }

      if (toWrite.length) {
        // 2. Balance: one upsert for the whole batch.
        const acc = await client.query<{ balance: string }>(
          `INSERT INTO accounts (account_id, balance)
           SELECT $1::text, COALESCE(sum(a), 0) FROM unnest($2::numeric[]) AS a
           ON CONFLICT (account_id) DO UPDATE SET balance = accounts.balance + EXCLUDED.balance, updated_at = now()
           RETURNING balance`,
          [accountId, toWrite.map((ev) => ev.event.amount)],
        );

        // 3. Ledger rows in offset order. Each row's balance is the final balance minus
        //    the amounts of the rows after it in this batch.
        await client.query(
          `INSERT INTO ledger (event_id, account_id, seq, amount, balance, produced_at, status)
           SELECT t.event_id, $1::text, t.seq, t.amount,
                  $2::numeric - COALESCE(sum(t.amount) OVER (ORDER BY t.ord ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING), 0),
                  t.produced_at,
                  CASE WHEN t.is_pending THEN 'pending' ELSE 'settled' END
           FROM unnest($3::uuid[], $4::bigint[], $5::numeric[], $6::timestamptz[], $7::boolean[])
                WITH ORDINALITY AS t(event_id, seq, amount, produced_at, is_pending, ord)
           ORDER BY t.ord`,
          [
            accountId,
            acc.rows[0].balance,
            toWrite.map((ev) => ev.event.event_id),
            toWrite.map((ev) => ev.event.seq),
            toWrite.map((ev) => ev.event.amount),
            toWrite.map((ev) => ev.event.produced_at),
            toWrite.map((ev) => pendingIds.has(ev.event.event_id)),
          ],
        );
        for (const ev of toWrite) result.applied.push(ev.event.event_id);
      }
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }

    const now = Date.now();
    const hot = String(accountId === this.hotAccount);
    const written = new Set(result.applied);
    for (const { event: e } of events) {
      if (!written.delete(e.event_id)) continue;
      ingestToLedger.observe({ design: this.design, path, hot }, (now - Date.parse(e.produced_at)) / 1000);
    }
    ledgerWrites.inc({ design: this.design, path }, result.applied.length);
    const pendingCount = result.applied.filter((id) => pendingIds.has(id)).length;
    if (pendingCount) pendingWrites.inc({ design: this.design }, pendingCount);
    if (result.duplicates.length) duplicatesSkipped.inc({ design: this.design, source: 'inbox' }, result.duplicates.length);
    return result;
  }

  /**
   * Leases up to `limit` pending rows for `leaseMs`. SKIP LOCKED lets several workers
   * (one per consumer process) pull from the same table without blocking each other.
   */
  async claimPending(limit: number, leaseMs: number): Promise<PendingRow[]> {
    const { rows } = await this.pool.query<PendingRow>(
      `UPDATE ledger l
       SET locked_until = now() + ($2 * interval '1 millisecond'), attempts = l.attempts + 1
       WHERE l.id IN (
         SELECT id FROM ledger
         WHERE status = 'pending' AND (locked_until IS NULL OR locked_until < now())
         ORDER BY id
         LIMIT $1
         FOR UPDATE SKIP LOCKED
       )
       RETURNING l.id, l.event_id, l.account_id, l.seq, l.amount, l.produced_at, l.attempts,
                 EXTRACT(EPOCH FROM (now() - l.created_at)) AS age_seconds`,
      [limit, leaseMs],
    );
    return rows;
  }

  /** Fraud approved a pending row. Returns false if another worker already settled it. */
  async settleApproved(eventId: string): Promise<boolean> {
    const res = await this.pool.query(
      `UPDATE ledger SET status = 'settled', settled_at = now(), locked_until = NULL
       WHERE event_id = $1 AND status = 'pending'`,
      [eventId],
    );
    return (res.rowCount ?? 0) > 0;
  }

  /**
   * Fraud rejected a pending row: mark it reversed, give the money back to the account
   * and append a reversal row. All in one transaction.
   */
  async settleRejected(row: PendingRow): Promise<void> {
    const amount = Number(row.amount);
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(`UPDATE ledger SET status = 'reversed', settled_at = now(), locked_until = NULL WHERE event_id = $1`, [
        row.event_id,
      ]);
      const acc = await client.query<{ balance: string }>(
        `UPDATE accounts SET balance = balance - $2, updated_at = now() WHERE account_id = $1 RETURNING balance`,
        [row.account_id, amount],
      );
      await client.query(
        `INSERT INTO ledger (event_id, account_id, seq, amount, balance, produced_at, status, kind, reversal_of, settled_at)
         VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, 'settled', 'reversal', $6, now())`,
        [row.account_id, row.seq, -Math.abs(amount), acc.rows[0].balance, row.produced_at, row.event_id],
      );
      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  async clearParked(eventIds: string[]): Promise<void> {
    if (eventIds.length) await this.pool.query('DELETE FROM parked_events WHERE event_id = ANY($1::uuid[])', [eventIds]);
  }

  async parkedAccounts(accountIds: string[]): Promise<Set<string>> {
    if (accountIds.length === 0) return new Set();
    const { rows } = await this.pool.query<{ account_id: string }>(
      'SELECT DISTINCT account_id FROM parked_events WHERE account_id = ANY($1::text[])',
      [accountIds],
    );
    return new Set(rows.map((r) => r.account_id));
  }

  async park(events: InboundEvent[], reason: string): Promise<void> {
    if (events.length === 0) return;
    await this.pool.query(
      `INSERT INTO parked_events (event_id, account_id, seq, reason)
       SELECT * FROM unnest($1::uuid[], $2::text[], $3::bigint[], $4::text[])
       ON CONFLICT (event_id) DO NOTHING`,
      [
        events.map((e) => e.event.event_id),
        events.map((e) => e.event.account_id),
        events.map((e) => e.event.seq),
        events.map(() => reason),
      ],
    );
  }
}
