import { mapLimit, sleep } from './concurrency';
import type { LedgerEvent } from './events';
import { FraudClient } from './fraud';
import type { PendingRow } from './ledger';
import { dlqEvents, settled } from './metrics';
import type { Runtime } from './processor';

/**
 * Resolves ledger rows that Design A wrote as 'pending' because the fraud check was slow.
 * It runs inside every consumer process. Rows are leased in the database, so several
 * workers can run side by side, and a crashed worker's rows are picked up again once
 * the lease expires.
 */
export class SettleWorker {
  private running = false;
  private loop?: Promise<void>;
  private readonly fraud: FraudClient;

  constructor(private readonly rt: Runtime) {
    // Own concurrency limit, so long settle calls never take slots from the main path.
    this.fraud = new FraudClient(rt.cfg.fraudUrl, rt.cfg.settleConcurrency);
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loop = this.run();
  }

  async stop(): Promise<void> {
    this.running = false;
    await this.loop;
  }

  private async run(): Promise<void> {
    const { cfg, log } = this.rt;
    while (this.running) {
      let claimed = 0;
      try {
        claimed = await this.pass();
      } catch (err) {
        log.warn({ err }, 'settle pass failed');
      }
      if (claimed < cfg.settleBatchSize) await sleep(cfg.settleIntervalMs);
    }
  }

  private async pass(): Promise<number> {
    const { cfg, ledger } = this.rt;
    const rows = await ledger.claimPending(cfg.settleBatchSize, cfg.settleLeaseMs);
    await mapLimit(rows, cfg.settleConcurrency, (row) => this.settleOne(row));
    return rows.length;
  }

  private async settleOne(row: PendingRow): Promise<void> {
    const { cfg, ledger, log } = this.rt;
    try {
      const verdict = await this.fraud.check(toEvent(row), cfg.settleFraudTimeoutMs);
      if (verdict === 'approved') {
        if (await ledger.settleApproved(row.event_id)) settled.inc({ result: 'approved' });
        return;
      }
      if (verdict === 'rejected') {
        await this.reverse(row, 'fraud_rejected');
        return;
      }
      // No verdict yet. The lease expires and the row is retried; after the maximum
      // pending age it is reversed instead of waiting forever.
      if (row.age_seconds > cfg.pendingMaxAgeMs) await this.reverse(row, 'fraud_unavailable');
    } catch (err) {
      log.warn({ err, event_id: row.event_id }, 'settle failed, will retry after the lease expires');
    }
  }

  private async reverse(row: PendingRow, reason: string): Promise<void> {
    const { cfg, ledger, producer } = this.rt;
    await ledger.settleRejected(row);
    await producer.send({
      topic: cfg.dlqTopic,
      messages: [{ key: row.account_id, value: JSON.stringify(toEvent(row)), headers: { reason } }],
    });
    dlqEvents.inc({ design: cfg.design, reason });
    settled.inc({ result: reason });
  }
}

function toEvent(row: PendingRow): LedgerEvent {
  return {
    event_id: row.event_id,
    account_id: row.account_id,
    seq: Number(row.seq),
    amount: Number(row.amount),
    produced_at: new Date(row.produced_at).toISOString(),
  };
}
