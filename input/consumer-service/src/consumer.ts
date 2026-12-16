import { Kafka, logLevel } from 'kafkajs';
import Redis from 'ioredis';
import pino from 'pino';
import { config } from './config';
import { pool } from './db';
import { fraudLatency, ingestToLedger, ledgerWrites, serveMetrics } from './metrics';

const log = pino({ level: config.logLevel, name: 'consumer' });
const redis = new Redis(config.redisUrl);
const kafka = new Kafka({ clientId: 'ingest-svc', brokers: config.kafkaBrokers, logLevel: logLevel.WARN });
const consumer = kafka.consumer({
  groupId: config.groupId,
  sessionTimeout: 30000,
  rebalanceTimeout: 30000,
  heartbeatInterval: 3000,
  maxWaitTimeInMs: 100,
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// TODO(ingest): split this up, it's getting hard to follow
async function run() {
  await consumer.connect();
  await consumer.subscribe({ topic: config.topic, fromBeginning: false });
  serveMetrics(config.metricsPort);

  await consumer.run({
    autoCommit: true,
    autoCommitInterval: 5000,
    partitionsConsumedConcurrently: 6,
    eachBatchAutoResolve: false,
    eachBatch: async ({ batch, resolveOffset, heartbeat, isRunning, isStale }) => {
      const done: string[] = [];
      for (let i = 0; i < batch.messages.length; i += config.concurrency) {
        if (!isRunning() || isStale()) break;
        const group = batch.messages.slice(i, i + config.concurrency);

        await Promise.all(
          group.map(async (message) => {
            const evt = JSON.parse(message.value!.toString());

            if (await redis.get(`evt:${evt.event_id}`)) {
              resolveOffset(message.offset);
              return;
            }

            let approved = false;
            for (let attempt = 1; attempt <= 3; attempt++) {
              const started = Date.now();
              try {
                const res = await fetch(config.fraudUrl, {
                  method: 'POST',
                  headers: { 'content-type': 'application/json' },
                  body: JSON.stringify({ event_id: evt.event_id, account_id: evt.account_id, amount: evt.amount }),
                  signal: AbortSignal.timeout(10000),
                });
                approved = (await res.json()).approved === true;
                fraudLatency.observe((Date.now() - started) / 1000);
                break;
              } catch (err) {
                log.warn({ err, event_id: evt.event_id, attempt }, 'fraud check failed, retrying');
                await sleep(2000 * attempt);
              }
            }
            if (!approved) {
              log.warn({ event_id: evt.event_id }, 'event not approved, skipping');
              resolveOffset(message.offset);
              return;
            }

            const client = await pool.connect();
            try {
              await client.query('BEGIN');
              const acc = await client.query(
                `INSERT INTO accounts (account_id, balance) VALUES ($1, $2)
                 ON CONFLICT (account_id) DO UPDATE SET balance = accounts.balance + EXCLUDED.balance, updated_at = now()
                 RETURNING balance`,
                [evt.account_id, evt.amount],
              );
              await client.query(
                `INSERT INTO ledger (event_id, account_id, seq, amount, balance, produced_at)
                 VALUES ($1, $2, $3, $4, $5, $6)`,
                [evt.event_id, evt.account_id, evt.seq, evt.amount, acc.rows[0].balance, evt.produced_at],
              );
              await client.query('COMMIT');
              ledgerWrites.inc();
              ingestToLedger.observe((Date.now() - Date.parse(evt.produced_at)) / 1000);
            } catch (err) {
              await client.query('ROLLBACK');
              log.error({ err, event_id: evt.event_id }, 'ledger write failed');
            } finally {
              client.release();
            }

            done.push(evt.event_id);
            resolveOffset(message.offset);
          }),
        );
        await heartbeat();
      }

      if (done.length) {
        const pipe = redis.pipeline();
        done.forEach((id) => pipe.set(`evt:${id}`, '1', 'EX', 3600));
        await pipe.exec();
      }
    },
  });
}

run().catch((err) => {
  log.error({ err }, 'consumer crashed');
  process.exit(1);
});

for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, async () => {
    await consumer.disconnect().catch(() => undefined);
    process.exit(0);
  });
}
