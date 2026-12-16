# payments-ingest

## Run locally

```bash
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
```

- Grafana: http://localhost:3000 (dashboard "Payments Ingest")
- Postgres: `localhost:5433`, user/password/db `ledger`
- Redis: `localhost:6379`
- Kafka: `localhost:9092`, topic `payments.events`
- Fraud check: `http://localhost:8081/check`
