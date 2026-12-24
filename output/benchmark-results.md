# Benchmark: Design A (pending entries) vs Design B

Reference runs on a MacBook Air (arm64, Docker Desktop with 8 CPUs and 4 GB). Everything runs on
this one machine: Kafka, Postgres, Redis, the fraud stub, the gateway, k6 and the consumers.
Re-measure on camera with `./bench/run-benchmark.sh A` and `./bench/run-benchmark.sh B`
(see the README for the `TOPIC`, `DB_NAME` and `GATEWAY_PORT` settings).

## Setup (same for both designs)

- Load: k6 `constant-arrival-rate`, 30% of the traffic on `merchant-001`, the rest across 500 accounts.
- Topic with 6 partitions, keyed by `account_id`.
- Fraud stub: 20 ms ±5 ms, and 2% of calls take 2–5 s.
- Faults: second consumer joins at 40 s, Redis `FLUSHALL` at 60 s, first consumer `kill -9` at 80 s.
- Latency is `created_at - produced_at` per ledger row, measured in Postgres, for `kind = 'entry'` rows.
- Design A runs with `PENDING_ON_SLOW=true` and `FRAUD_FAST_TIMEOUT_MS=100`.

## Limits

| Limit | Target |
|---|---|
| Duplicate ledger rows | 0 |
| Out-of-order rows per account | 0 |
| p99 ingest-to-ledger latency | ≤ 300 ms |

## Results at 1,000 msg/s, 120 s (all three faults happen under load)

| Metric | Design A | Design B |
|---|---|---|
| Events produced | 119,207 | 119,830 |
| Duplicates | **0** | **0** |
| Out-of-order | **0** | **0** |
| p50, all rows | 118 ms | 1,385 ms |
| p99, all rows | 27,974 ms | 101,558 ms |
| p50 / p99, hot account | 139 ms / 1,248 ms | 68,903 ms / 103,475 ms |
| Backlog drained after the load ended | 1 s | 105 s |

Design A p99 by 10 s of load:

| Seconds | 0 | 10 | 20 | 30 | 40 (join) | 50 | 60 (flush) | 70 | 80 (crash) | 90 | 100 | 110 |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| p99 ms | 330 | 210 | 211 | 212 | 388 | 1,602 | 1,184 | 263 | 30,857 | 26,042 | 17,047 | 8,054 |

Reading it:

- In steady state, Design A's p99 is about 210 ms, under the 300 ms limit.
- A rebalance costs about 0.4–1.6 s at p99 while partitions move.
- A hard crash (`kill -9`) costs up to the 30 s session timeout. Kafka cannot reassign the dead
  consumer's partitions before then, so the whole-run p99 is dominated by that window.
- Design B grows a backlog on the hot account. With a 2% slow-call rate, `merchant-001` always has
  an event parked, so park-by-key sends most of its traffic through the retry path.

## Results at 1,000 msg/s, 60 s (the crash happens after the load ends)

| Metric | Design A |
|---|---|
| Events produced | 60,001 |
| Duplicates / out-of-order | 0 / 0 |
| p50, all rows | 108 ms |
| **p99, all rows** | **294 ms** |
| p99, hot account | 354 ms (limit missed) |
| p99, window where the 2nd consumer joined | 463 ms (limit missed) |

## Results at 2,000 msg/s, 60 s

| Metric | Design A |
|---|---|
| Events produced | 108,017 (k6 dropped about 12,000 of its target) |
| Duplicates / out-of-order | 0 / 0 |
| p50 / p99, all rows | 688 ms / 8,360 ms |
| Rows written as pending | 12,895 of 108,017 |

At this rate the laptop is saturated: k6, the gateway, two consumers, Kafka, Postgres and the stub
compete for CPU, fast fraud calls start to time out, and latency grows from the first 10 s.
This is a hardware limit and not a design result.

## Before and after (Design A, 2,000 msg/s, 120 s, same faults)

| | Wait for fraud before writing | Pending entries, per-event SQL |
|---|---|---|
| p50 | 43,136 ms | 3,042 ms |
| p99 | 278,137 ms | 32,096 ms |
| Backlog drained after the load | 287 s | 23 s |

The version that waits for fraud is `PENDING_ON_SLOW=false`.

## What was changed to get here

1. A slow fraud call no longer holds the batch. Past `FRAUD_FAST_TIMEOUT_MS` the event is written in
   order as `pending` and a settle worker resolves it in the background.
2. `applyInOrder` writes each account's batch with 3 set-based statements instead of 3 per event.
   Hot-account p99 at 1,000 msg/s went from 422 ms (per-event SQL, 150 ms timeout) to 354 ms
   (set-based SQL, 100 ms timeout). The two changes were made together, so the gain is not split between them.
3. The fast timeout was lowered from 150 ms to 100 ms. Normal calls take about 20 ms, and with 2%
   slow calls nearly every batch contains one call that waits the full timeout.

## Reading the numbers

- **p50** is the typical event. Half of the events are written faster than this.
- **p99** is the tail. 99 of every 100 events are written faster than this.
- Duplicates and out-of-order must be 0 in every run. A latency number is only meaningful if both are 0.

## Decision

Design A with pending entries meets the correctness limits in every run and the p99 limit in steady
state at 1,000 msg/s. It does not meet p99 ≤ 300 ms through a rebalance, through a crash, or at
2,000 msg/s on this machine.
