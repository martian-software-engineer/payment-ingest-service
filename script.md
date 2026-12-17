## 1. Introduction (about 22 seconds)
"This is a payments ingest service. Transactions come in through a gateway, go into Kafka, and a consumer checks each one for fraud and writes it to a Postgres ledger. Clients are reporting duplicate ledger entries, balances updated out of order, and a growing backlog at peak load. My task is to find out why, fix it, and prove the fix under load."

## 2. What the service is and does
"The gateway accepts HTTP events and publishes them to the Kafka topic payments.events. The topic has 6 partitions and the key is the account ID, so all events for one account land in one partition and keep their order.

The consumer reads those events. For each one it calls a fraud-check service, then writes a row to the ledger table and updates the account balance in Postgres. Redis is used as a cache of events already processed.

The numbers: about 2,000 events per second, 500 regular accounts, and one merchant account that produces about 30% of the traffic. The fraud check takes about 20 ms normally, but 2% of calls take 2 to 5 seconds."

## 3. Symptoms (cause still unknown)
"Here's what clients see, and I don't know the cause yet. One: the same transaction shows up more than once in the ledger. Two: for the same account, an update with a lower sequence number is written after a higher one, so the history is out of order. Three: the consumer falls behind. The backlog grows, and one partition grows faster than the others. I'll reproduce all three now."

(On screen: start the gateway and consumer, run the load, show Grafana, kill the consumer once, restart, show Kafka lag and the DataGrip queries.)

## 4. Technical explanation of each issue
(Say this after you've diagnosed on camera, in your own words.)

"Duplicates. The consumer commits Kafka offsets automatically every 5 seconds, independent of the database writes. If it dies after writing rows but before the next commit, the replacement consumer starts from the old offset and processes those messages again. The ledger has no unique constraint, and the Redis check is written after the batch and can be evicted, so nothing stops the second write.

Out of order. The consumer processes messages in groups with Promise.all. Two events for the same account in the same group run at the same time, and whichever finishes first is written first.

Lag. A slow fraud call stalls the whole batch, and failed calls sleep before retrying. The consumer only heartbeats between groups, so a long stall can make Kafka remove it from the group. The rebalance then replays messages, which causes more duplicates and more lag. The hot account makes its partition the slowest."

## 5. Goals for performance and behavior
"Correctness first: zero duplicate ledger rows and zero out-of-order updates per account, including after a rebalance, a consumer crash, and a Redis flush.

Performance: sustain [your rate, for example 1,000] events per second with p99 ingest-to-ledger latency of [your target], and the lag has to recover after a rebalance instead of growing.

I'll also account for the fraud-check spikes, the hot account, and the fact that Redis can lose keys, so Redis can't be the source of truth."

## 6. The two solutions, configuration and files
"Both designs sit behind one Processor interface and are selected with the DESIGN environment variable.

Shared pieces.

Migration 002_inbox_table.sql moves the existing duplicates to a quarantine table, rebuilds the balances, and adds an inbox table plus a unique index on account and event.
ledger.ts applies one account's events in order in a single transaction. It inserts into the inbox first, and a replay is skipped.
dedupe-cache.ts keeps Redis as a fast path only. A miss is never trusted.
fraud.ts wraps the fraud call with timeouts, and a retry that respects a deadline.
processor.ts has the shared helpers: heartbeats during a batch, and offset commits only after the database work.
config.ts holds the settings. The important ones are BATCH_BUDGET_MS, which must stay below the session timeout, FRAUD_FAST_TIMEOUT_MS, and APPLY_CONCURRENCY.

### Design A. 
For each batch, all fraud checks start at once, each account's events are applied in order, and the offset is committed once at the end. Replays are harmless because of the inbox. It's simple. Its weakness is that the slowest fraud call holds the partition.

### Design B. 
The main path gives the fraud call only 150 ms. A slower event is parked: recorded in the parked_events table and sent to a retry topic. To keep order, every newer event for that account is parked behind it until the retry consumer applies them. The parked state is in Postgres, not Redis. It frees the main path, but adds a retry topic, a second consumer, and more complexity."

## 7. How to read the results
"For each design I run the same load and the same faults: a second consumer joins, Redis is flushed, and the first consumer is killed. In DataGrip, I check three things. Duplicates must be zero. Out-of-order must be zero. And the parked table must be empty at the end. In Grafana, the lag panel should come back down after the faults. The latency panel shows p99, and the line to compare against is [your target]. The throughput panel shows produced versus written. If written stays below produced, the backlog is growing. Then I compare the two designs on the same numbers, and the one that meets the limits wins."

## 8. Closure (about 3 minutes, under the 4-minute limit)
(Check first that every item in Section 1 is covered.)

"With that, I have completed [the goal: finding and fixing the duplicate, out-of-order, and lag problems in the payments ingest service and choosing a design based on measured results]. My finished file is [file name, for example benchmark-results.md, together with the consumer service and the migration], saved in [location, for example the payments-service/output folder].

Verification. I checked it three ways. First, I ran the same load and fault schedule against both designs. Second, I counted duplicates and out-of-order rows in Postgres, and both are zero. Third, I wrote an integration test that forces two rebalances, a Redis flush, and slow and rejected fraud calls, and it passes in CI.

Key decisions. I didn't trust Redis for idempotency, because it can evict keys under memory pressure, so the Postgres inbox is the source of truth. I committed offsets only after the database transaction, so a crash can replay messages but can't lose them or double-write them. And I kept per-account ordering as a hard requirement, which is why Design B parks everything behind a slow event instead of letting newer events overtake it.

Challenges. The hardest part was ordering with the retry topic. A naive retry lets a newer event overtake a retried one. Parking by account fixes it, but it sends more traffic through the slower path. The hot account makes that worst, so I checked the result by measuring, not by reasoning.

Quality and weak spots. Correctness holds in every run. The latency number is [your result], and [say honestly whether it met the target and why or why not].

Hindsight. Next time, I'd test the slow fraud calls earlier, and I'd consider writing the ledger entry as pending and settling it after the fraud result, so a slow call doesn't hold up the whole partition.

The task is now complete."