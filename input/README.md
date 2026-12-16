# payments-ingest

## Run locally

```bash
docker compose down -v
docker compose up -d
cd consumer-service
npm install
npm run migrate
npm run gateway   # terminal 1, HTTP :8080 -> Kafka
npm start         # terminal 2, consumer
#About 30–60 s into the load, find the consumer process and kill it hard:
pgrep -f "src/consumer.ts"
kill -9 <pid>
Ab
```

Load:

```bash
k6 run k6/ingest-load.js            # or open it in k6 Studio
docker run --rm -v "$PWD/k6:/scripts" -e GATEWAY_URL=http://host.docker.internal:8080/events -e RATE=1000 grafana/k6:0.54.0 run /scripts/ingest-load.js
```

- Grafana: http://localhost:3000 (dashboard "Payments Ingest")
- Postgres: `localhost:5433`, user/password/db `ledger`
- Redis: `localhost:6379`
- Kafka: `localhost:9092`, topic `payments.events`
- Fraud check: `http://localhost:8081/check`



## Part 1: What the service does (4 min)
- Screen: WebStorm, docker-compose.yml, then consumer.ts.
- Say:
    - A payments ingest service. Events go from a gateway into Kafka, and a consumer checks fraud and writes to a Postgres ledger.
        - Give the numbers: 2,000 msg/s, 6 partitions keyed by account, 2% of - The symptoms reported by clients: duplicate entries, out-of-order balances, growing lag.
- Don't say what the cause is. You haven't found it yet.

## Part 2: Run it and reproduce (8 min)
- Screen: terminals, k6, Grafana, DataGrip.
- Do:
    - Start the gateway and the consumer.
    - Run the load: RATE=1000 DURATION=120s via the Docker k6 command.
    - Show Grafana: throughput versus ledger writes and the lag climbing.
    - About 40 s in, run kill -9 on the consumer, then restart it.
    - Run kafka-consumer-groups.sh --describe and point at the lag on the hot partition.
    - In DataGrip, show duplicates and out-of-order rows.
- Say: why each tool: Kafka CLI for offsets, Grafana for trends, DataGrip for correctness.
## Part 3: Diagnose (7 min)
- Screen: WebStorm consumer.ts, Redis Insight.
- Think aloud through:
    - Why did duplicates appear only after the crash?
    - What does the consumer commit, and when relative to the DB write?
    - What does Redis give you (open Redis Insight, show the evt: keys), and could it be lost?
    - Why is partition 0 lagging more than the others?
- Say: the cause you found, in your words.
## Part 4: Alternatives and trade-offs (5 min)
- Screen: WebStorm, a scratch file or a whiteboard app.
- Lay out each option with what it costs:
    - Design A: commit after the DB transaction, inbox table, bounded retries.
    - Design B: retry topic, with the ordering hazard (a newer event overtakes the retried one) and park-by-key.
    - Redis-only dedupe: rejected, because allkeys-lru can evict keys.
    - Whichever latency option you chose for the 300 ms target.
- Say: which you expect to win and what would change your mind.
## Part 5: Build the fix (15 min)
- Screen: WebStorm.
- Do:
    - Write 002_inbox_table.sql and run it.
    - Write the Processor interface and Design A.
    - Write Design B, or the alternative you chose.
    - Rewrite the consumer entry point to choose a design by config.
- Say: each decision as you make it. These are your judgment calls.
- Time-saver: keep Design B small. If time runs short, say what you'd do next rather than finishing every edge.
## Part 6: Benchmark and decide (8 min)
- Screen: terminal, Grafana, DataGrip.
- Do:
    - Run the same load and the same crash for each design. Use RATE=1000 DURATION=60s so each run is short.
    - While a run drains, explain what you're comparing.
    - Compare duplicates, out-of-order, p99, and lag in DataGrip and Grafana.
- Say: which design the numbers support, and where it falls short of the target. Say plainly if neither meets 300 ms and what you'd do about it.
## Part 7: Lock in and close (5 min)
- Screen: WebStorm, terminal, GitHub.
- Do:
    - Write the integration test and run it.
    - Write the GitHub Actions workflow.
    - Fill in benchmark-results.md with your numbers.
- Say: a short summary of the decision, the trade-off you accepted, and what you'd monitor in production.
