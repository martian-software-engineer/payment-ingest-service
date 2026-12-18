# File order: from `input` to `output`

This order keeps the code runnable at each step. Files that both designs use are in the A section, marked "also B". Where a shared file has a few lines that only B needs, the note says which lines to add later.

All paths are under `output/`.

## Part 1: Design A (and the shared base)

1. **`consumer-service/migrations/002_inbox_table.sql`** (also B). Create it and run `npm run migrate`.
   - Sections 1–4 (quarantine duplicates, rebuild balances, `inbox`, unique index) are for A.
   - Section 5 (`parked_events`) is only for B, so you can add it in part 2.
   - `migrate.ts` is unchanged.
2. **`docker-compose.yml`** (also B). Change the topic creation so it also creates `payments.events.dlq`. A needs the DLQ topic. B also needs `payments.events.retry`, so you can add the loop with all three topics now.
3. **`src/config.ts`** (also B). Replace the plain object with `loadConfig()` and the `ServiceConfig` type.
   - A needs `design`, `dlqTopic`, `fraudTimeoutMs`, `batchBudgetMs`, `fraudConcurrency`, `applyConcurrency`, and the session and heartbeat values.
   - Add the check that the batch budget is below the session timeout.
   - `retryTopic` and `fraudFastTimeoutMs` are only used by B.
4. **`src/db.ts`** (also B). Add `createPool(connectionString, max)` and keep the exported `pool`, which the gateway and `migrate.ts` use.
5. **`src/metrics.ts`** (also B). Add the label names (`design`, `path`, `hot`), the 0.15 bucket, `duplicatesSkipped`, and `dlqEvents`. Make `serveMetrics` return the server. `parkedEvents` is only for B.
6. **`src/events.ts`** (also B). Add `LedgerEvent`, `InboundEvent`, `parseMessage`, and `groupByAccount`.
7. **`src/concurrency.ts`** (also B). Add `Semaphore`, `mapLimit`, and `sleep`.
8. **`src/fraud.ts`** (also B). Add `FraudClient`.
   - A uses `checkUntil` (retries until the deadline).
   - `check` (single call, never throws) is used by both, and it is what B's main path uses.
9. **`src/dedupe-cache.ts`** (also B). Add the Redis cache (`knownDone`, `markDone`).
10. **`src/ledger.ts`** (also B). Add `LedgerStore.applyInOrder`. A needs this.
    - The `clearParked` parameter, `clearParked()`, `parkedAccounts()`, and `park()` are only for B. You can leave them out until part 2.
11. **`src/processor.ts`** (also B). Add the `Processor` interface, `createRuntime`/`closeRuntime`, `newConsumer`, `keepAlive`, `commitBatch`, `sendToDlq`, and `processOrdered`. B's retry consumer also uses `processOrdered`.
12. **`src/design-a.ts`**. Add the `DesignA` class. It subscribes to the main topic, processes each batch with `processOrdered`, and commits after the transaction.
13. **`src/service.ts`** (also B). Add `startService`. For now, use only `DesignA` here, because the import of `design-b.ts` would fail until the file exists.
14. **`src/main.ts`** (also B). Add the entry point: load the config, serve metrics, start the service, handle shutdown.
15. **`package.json`** (also B). Change `start` to `tsx src/main.ts` and add `start:a`. Delete `src/consumer.ts` once A works. The `start:b` script can wait.
16. **Check A.** Run `npm run migrate`, `npm run gateway`, `npm run start:a`, then k6. Check for duplicates and for `seq` order in the ledger.

### Verification and tooling for A (also used for B)

17. **`sql/checks.sql`**. Correctness queries for duplicates, order, and balances.
18. **`test/rebalance.integration.test.ts`**. Also add `jest` to `package.json` (`test` script, `jest` block, dev dependencies) and `"types": ["node", "jest"]` plus the `test/**` include in `tsconfig.json`.
19. **`bench/run-benchmark.sh`** and **`benchmark-results.md`**.
20. **`.github/workflows/ingest-regression.yml`**. Runs the test for each design.
21. **`grafana/dashboards/lag-dashboard.json`**. Adds the hot-versus-others latency panel. The retry-topic lag expression only has data for B.
22. **`k6/ingest-load.js`**. Only the default `GATEWAY_URL` changed, from `MacBook-Air.local` to `localhost`.
23. **`README.md`**.

## Part 2: Design B

Everything in part 1 is the base. Now add these:

1. **`migrations/002_inbox_table.sql`**, section 5. Add the `parked_events` table and its index on `account_id`, then re-run the migration. If you already applied the file, add this as a new file or reset the database, because the migration runner skips applied files by name.
2. **`src/config.ts`**. Make sure `retryTopic` (default `<topic>.retry`) and `fraudFastTimeoutMs` (default 150) are present.
3. **`docker-compose.yml`**. Confirm the `payments.events.retry` topic is created, and recreate the stack if needed.
4. **`src/metrics.ts`**. Add `parkedEvents`, labeled by reason.
5. **`src/ledger.ts`**. Add the `clearParked` parameter on `applyInOrder`, which deletes the event's row in the same transaction. Add `clearParked()`, `parkedAccounts()`, and `park()`.
6. **`src/design-b.ts`**. Add the `DesignB` class:
   - Main consumer: fast-path fraud check (150ms), apply the in-order prefix, park the rest in Postgres and the retry topic.
   - Retry consumer in group `ingest-svc-retry`: `processOrdered(..., 'retry', ..., true)`.
7. **`src/service.ts`**. Import `DesignB` and choose it when `cfg.design === 'B'`.
8. **`package.json`**. Add `"start:b": "DESIGN=B tsx src/main.ts"`.
9. **Check B.** Run `npm run start:b` with the same load.
   - Look at `parked_events_total` in Prometheus and at the `parked_events` table.
   - Run `TEST_DESIGNS=B npm test`.
   - Run `./bench/run-benchmark.sh B` to compare it with A.

> **Caution:** in part 1, step 13, `service.ts` must not import `design-b.ts` until that file exists. `tsx` doesn't type-check, so the error would only show when the process starts.
