export type Design = 'A' | 'B';

export interface ServiceConfig {
  design: Design;
  kafkaBrokers: string[];
  topic: string;
  retryTopic: string;
  groupId: string;
  databaseUrl: string;
  redisUrl: string;
  fraudUrl: string;
  hotAccount: string;
  fraudTimeoutMs: number;
  fraudFastTimeoutMs: number;
  batchBudgetMs: number;
  fraudConcurrency: number;
  applyConcurrency: number;
  sessionTimeoutMs: number;
  heartbeatIntervalMs: string;
  metricsPort: number;
  gatewayPort: number;
  gatewayMetricsPort: number;
  logLevel: string;
}

const env = process.env;

export function loadConfig(overrides : Partial<ServiceConfig>  = {}) : ServiceConfig {
  const topic = overrides.topic ?? env.KAFKA_TOPIC  ?? 'payments.events';
  const design = (overrides.design ?? env.DESIGN ?? 'A').toUpperCase();

  if (design !== 'A' && design !== 'B') throw new Error(`Design must be A or B, got ${design}`);

  const cfg : ServiceConfig = {
    kafkaBrokers: (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    topic,
    groupId: process.env.KAFKA_GROUP_ID ?? 'ingest-svc',
    databaseUrl: process.env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5433/ledger',
    redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6379',
    fraudUrl: process.env.FRAUD_URL ?? 'http://localhost:8081/check',
    metricsPort: Number(process.env.METRICS_PORT ?? 9464),
    gatewayPort: Number(process.env.GATEWAY_PORT ?? 8080),
    gatewayMetricsPort: Number(process.env.GATEWAY_METRICS_PORT ?? 9465),
    logLevel: process.env.LOG_LEVEL ?? 'info',
    retryTopic: process.env.RETRY_TOPIC ?? `${topic}.retry`,
    dlqTopic: env.KAFKA_DLQ_TOPIC ?? `${topic}.dlq`,
    hotAccount: env.HOT_ACCOUNT ?? 'merchant-001',
    fraudTimeoutMs: Number(env.FRAUD_TIMEOUT_MS ?? 6000),
    fraudFastTimeoutMs: Number(env.FRAUD_FAST_TIMEOUT ?? 150),
    batchBudgetMs: 15000,
    fraudConcurrency: 256,
    applyConcurrency: 16,
    sessionTimeoutMs: 30000,
    heartbeatIntervalMs: 3000,
    ...overrides,
    design,
  } as ServiceConfig;

  if (cfg.batchBudgetMs >= cfg.sessionTimeoutMs) {
    throw new Error('BATCH_BUDGET_MS must be lower than SESSION_TIMEOUT_MS');
  }

  return cfg;
}

export const config = loadConfig();
