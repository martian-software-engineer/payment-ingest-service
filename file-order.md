# File order: from `input` to `output`

This order keeps the code runnable at each step. Files that both designs use are in the A section, marked "also B". Where a shared file has a few lines that only B needs, the note says which lines to add later.

All paths are under `output/`.

## Part 1: Design A (and the shared base)

1. **`consumer-service/migrations/002_inbox_table.sql`** (also B). Create it and run `npm run migrate`.
   - Sections 1–4 (quarantine duplicates, rebuild balances, `inbox`, unique index) are for A.
   - Section 6 (pending columns on `ledger`: `status`, `kind`, `reversal_of`, `settled_at`, `attempts`, `locked_until`, plus the partial index on pending rows) is also for A. Add it now, because A writes slow events as `pending`.
   - Section 5 (`parked_events`) is only for B, so you can add it in part 2.
   - `migrate.ts` is unchanged.
2. **`docker-compose.yml`** (also B). Change the topic creation so it also creates `payments.events.dlq`. A needs the DLQ topic. B also needs `payments.events.retry`, so you can add the loop with all three topics now.
3. **`src/config.ts`** (also B). Replace the plain object with `loadConfig()` and the `ServiceConfig` type.
   - A needs `design`, `dlqTopic`, `fraudTimeoutMs`, `fraudFastTimeoutMs` (default 100 ms), `batchBudgetMs`, `fraudConcurrency`, `applyConcurrency`, and the session and heartbeat values.
   - A also needs the pending settings: `pendingOnSlow` (`PENDING_ON_SLOW`, default true), `settleIntervalMs`, `settleBatchSize`, `settleConcurrency`, `settleFraudTimeoutMs`, `settleLeaseMs` and `pendingMaxAgeMs`.
   - Add the check that the batch budget is below the session timeout.
   - `retryTopic` is only used by B.
4. **`src/db.ts`** (also B). Add `createPool(connectionString, max)` and keep the exported `pool`, which the gateway and `migrate.ts` use.
5. **`src/metrics.ts`** (also B). Add the label names (`design`, `path`, `hot`), the 0.15 bucket, `duplicatesSkipped`, and `dlqEvents`. Add `pendingWrites` and `settled` for the pending path. Make `serveMetrics` return the server. `parkedEvents` is only for B.
6. **`src/events.ts`** (also B). Add `LedgerEvent`, `InboundEvent`, `parseMessage`, and `groupByAccount`.
7. **`src/concurrency.ts`** (also B). Add `Semaphore`, `mapLimit`, and `sleep`.
8. **`src/fraud.ts`** (also B). Add `FraudClient`.
   - `check` (single call, never throws) is what A's fast path, A's settle worker and B's main path use.
   - `checkUntil` (retries until the deadline) is used by `processOrdered`, which A uses only when `PENDING_ON_SLOW=false`, and which B's retry consumer uses.
9. **`src/dedupe-cache.ts`** (also B). Add the Redis cache (`knownDone`, `markDone`).
10. **`src/ledger.ts`** (also B). Add `LedgerStore.applyInOrder`. A needs this.
    - It writes each account batch with 3 set-based statements (inbox, balance, ledger rows in order). It takes a set of event ids to write as `pending`.
    - Add `claimPending`, `settleApproved` and `settleRejected` for the settle worker. They are only used by A.
    - The `clearParked` parameter, `clearParked()`, `parkedAccounts()`, and `park()` are only for B. You can leave them out until part 2. `pendingIds` is the 5th parameter of `applyInOrder`, after `clearParked`.
11. **`src/processor.ts`** (also B). Add the `Processor` interface, `createRuntime`/`closeRuntime`, `newConsumer`, `keepAlive`, `commitBatch`, `sendToDlq`, and `processOrdered`. B's retry consumer also uses `processOrdered`.
12. **`src/settle-worker.ts`** (new, A only). Add the `SettleWorker` class: a loop that claims pending rows with a lease, calls fraud with its own concurrency limit, and settles each row (approve, or reverse with a reversal row, a balance adjustment and a DLQ message). It must exist before `design-a.ts`, which imports it.
13. **`src/design-a.ts`**. Add the `DesignA` class. It subscribes to the main topic and starts the settle worker.
    - With `PENDING_ON_SLOW=true` each batch gets one fast fraud call per event. Approved events are written as `settled`, slow or failed ones as `pending`, rejected ones go to the DLQ, and offsets are committed after the transactions.
    - With `PENDING_ON_SLOW=false` it calls `processOrdered` instead, which waits for fraud. Use this as the baseline.
14. **`src/service.ts`** (also B). Add `startService`. For now, use only `DesignA` here, because the import of `design-b.ts` would fail until the file exists.
15. **`src/main.ts`** (also B). Add the entry point: load the config, serve metrics, start the service, handle shutdown.
16. **`package.json`** (also B). Change `start` to `tsx src/main.ts` and add `start:a`. Delete `src/consumer.ts` once A works. The `start:b` script can wait.
17. **Check A.** Run `npm run migrate`, `npm run gateway`, `npm run start:a`, then k6. Check for duplicates and for `seq` order in the ledger. Also run `SELECT status, count(*) FROM ledger GROUP BY 1` to see pending rows being settled by the worker.

### Verification and tooling for A (also used for B)

18. **`sql/checks.sql`**. Correctness queries for duplicates, order, and balances. The order and latency queries filter on `kind = 'entry'` so reversal rows are ignored, and there is a status count for pending rows.
19. **`test/rebalance.integration.test.ts`**. The test rejects only fast events, counts only `kind = 'entry'` rows, and asserts rows, duplicates, order and rejected-in-ledger. Also add `jest` to `package.json` (`test` script, `jest` block, dev dependencies) and `"types": ["node", "jest"]` plus the `test/**` include in `tsconfig.json`.
20. **`bench/run-benchmark.sh`** and **`benchmark-results.md`**. The script takes `TOPIC`, `DB_NAME`, `GATEWAY_PORT`, `RATE`, `DURATION_S` and `PENDING_ON_SLOW`, and prints latency per 10 s of load. Use a separate topic and database so it doesn't wipe your practice data.
21. **`.github/workflows/ingest-regression.yml`**. Runs the test for each design.
22. **`grafana/dashboards/lag-dashboard.json`**. Adds the hot-versus-others latency panel. The retry-topic lag expression only has data for B.
23. **`k6/ingest-load.js`**. Only the default `GATEWAY_URL` changed, from `MacBook-Air.local` to `localhost`.
24. **`README.md`**. Add the `settle-worker.ts` row and the benchmark settings.

## Part 2: Design B

Everything in part 1 is the base. Now add these:

1. **`migrations/002_inbox_table.sql`**, section 5. Add the `parked_events` table and its index on `account_id`, then re-run the migration. If you already applied the file, add this as a new file or reset the database, because the migration runner skips applied files by name.
2. **`src/config.ts`**. Make sure `retryTopic` (default `<topic>.retry`) is present. `fraudFastTimeoutMs` (default 100) already exists from part 1.
3. **`docker-compose.yml`**. Confirm the `payments.events.retry` topic is created, and recreate the stack if needed.
4. **`src/metrics.ts`**. Add `parkedEvents`, labeled by reason.
5. **`src/ledger.ts`**. Add the `clearParked` parameter on `applyInOrder`, which deletes the events' parked rows in the same transaction (one batched `DELETE` before the inbox insert). Add `clearParked()`, `parkedAccounts()`, and `park()`.
6. **`src/design-b.ts`**. Add the `DesignB` class:
   - Main consumer: fast-path fraud check (`fraudFastTimeoutMs`), apply the in-order prefix, park the rest in Postgres and the retry topic.
   - Retry consumer in group `ingest-svc-retry`: `processOrdered(..., 'retry', ..., true)`.
7. **`src/service.ts`**. Import `DesignB` and choose it when `cfg.design === 'B'`.
8. **`package.json`**. Add `"start:b": "DESIGN=B tsx src/main.ts"`.
9. **Check B.** Run `npm run start:b` with the same load.
   - Look at `parked_events_total` in Prometheus and at the `parked_events` table.
   - Run `TEST_DESIGNS=B npm test`.
   - Run `./bench/run-benchmark.sh B` to compare it with A.

> **Caution:** in part 1, step 13, `service.ts` must not import `design-b.ts` until that file exists. `tsx` doesn't type-check, so the error would only show when the process starts.
