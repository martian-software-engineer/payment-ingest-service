export const config = {
  kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
  topic: process.env.KAFKA_TOPIC ?? 'payments.events',
  groupId: process.env.KAFKA_GROUP_ID ?? 'ingest-svc',
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5433/ledger',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
  fraudUrl: process.env.FRAUD_URL ?? 'http://localhost:8081/check',
  concurrency: Number(process.env.CONSUMER_CONCURRENCY ?? 50),
  metricsPort: Number(process.env.METRICS_PORT ?? 9464),
  gatewayPort: Number(process.env.GATEWAY_PORT ?? 8080),
  gatewayMetricsPort: Number(process.env.GATEWAY_METRICS_PORT ?? 9465),
  logLevel: process.env.LOG_LEVEL ?? 'info',
};
