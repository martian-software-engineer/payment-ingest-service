import type { Consumer, EachBatchPayload } from 'kafkajs';
import { mapLimit } from './concurrency';
import { groupByAccount, parseMessage, type InboundEvent } from './events';
import type { Verdict } from './fraud';
import {
  commitBatch,
  keepAlive,
  newConsumer,
  processOrdered,
  sendToDlq,
  type Processor,
  type Runtime,
} from './processor';
import { SettleWorker } from './settle-worker';

/**
 * Design A: ordered inline processing.
 *
 * Default (PENDING_ON_SLOW=true), per batch:
 * - Every event gets one fraud call limited to FRAUD_FAST_TIMEOUT_MS.
 * - Approved events are written as 'settled', slow or failed ones as 'pending'. Both are
 *   written in offset order per account, so the ledger order never depends on fraud latency.
 * - Rejected events go to the DLQ and are not written.
 * - Offsets are committed once per batch, after the transactions.
 * - A settle worker resolves the pending rows in the background.
 *
 * PENDING_ON_SLOW=false: the batch waits for every fraud verdict (up to BATCH_BUDGET_MS)
 * before writing, which is the baseline for comparing latency.
 */
export class DesignA implements Processor {
  readonly design = 'A' as const;
  private readonly consumer: Consumer;
  private readonly worker?: SettleWorker;

  constructor(private readonly rt: Runtime) {
    this.consumer = newConsumer(rt, rt.cfg.groupId);
    if (rt.cfg.pendingOnSlow) this.worker = new SettleWorker(rt);
  }

  async start(): Promise<void> {
    await this.consumer.connect();
    await this.consumer.subscribe({ topic: this.rt.cfg.topic, fromBeginning: true });
    await this.consumer.run({
      autoCommit: false,
      eachBatchAutoResolve: false,
      partitionsConsumedConcurrently: 6,
      eachBatch: (payload) => this.handleBatch(payload),
    });
    this.worker?.start();
  }

  async stop(): Promise<void> {
    await this.worker?.stop();
    await this.consumer.disconnect();
  }

  private async handleBatch({ batch, resolveOffset, heartbeat, isRunning, isStale }: EachBatchPayload): Promise<void> {
    if (batch.isEmpty()) return;
    const { rt } = this;
    const stopHeartbeat = keepAlive(heartbeat, rt.cfg.heartbeatIntervalMs);
    try {
      const events = batch.messages.map(parseMessage);
      if (rt.cfg.pendingOnSlow) {
        await this.applyOptimistic(events);
      } else {
        await processOrdered(rt, events, 'main', Date.now() + rt.cfg.batchBudgetMs, false);
      }
      if (!isRunning() || isStale()) return;
      await commitBatch(rt, this.consumer, batch.topic, batch.partition, batch.lastOffset(), resolveOffset);
    } finally {
      stopHeartbeat();
    }
  }

  private async applyOptimistic(events: InboundEvent[]): Promise<void> {
    const { rt } = this;
    const done = await rt.cache.knownDone(events.map((e) => e.event.event_id));
    const todo = events.filter((e) => !done.has(e.event.event_id));

    const verdicts = new Map<string, Promise<Verdict>>();
    for (const e of todo) verdicts.set(e.event.event_id, rt.fraud.check(e.event, rt.cfg.fraudFastTimeoutMs));

    await mapLimit([...groupByAccount(todo)], rt.cfg.applyConcurrency, async ([accountId, list]) => {
      const toApply: InboundEvent[] = [];
      const rejected: InboundEvent[] = [];
      const pending = new Set<string>();
      for (const e of list) {
        const verdict = await verdicts.get(e.event.event_id)!;
        if (verdict === 'rejected') {
          rejected.push(e);
          continue;
        }
        toApply.push(e);
        if (verdict !== 'approved') pending.add(e.event.event_id);
      }
      const { applied } = await rt.ledger.applyInOrder(accountId, toApply, 'main', false, pending);
      await sendToDlq(rt, rejected, 'fraud_rejected');
      await rt.cache.markDone(applied);
    });
  }
}
