export type Design = 'A' | 'B';

export interface ServiceConfig {
  design: Design;
  kafkaBrokers: string[];
  topic: string;
  retryTopic: string;
  dlqTopic: string;
  groupId: string;
  databaseUrl: string;
  redisUrl: string;
  fraudUrl: string;
  hotAccount: string;
  /** Per-call fraud timeout on the ordered path (Design A, Design B retry path). */
  fraudTimeoutMs: number;
  /** Per-call fraud timeout on the fast path (Design A with pending, Design B); slower calls wait. */
  fraudFastTimeoutMs: number;
  /** Total time a batch may spend on fraud checks, kept well under sessionTimeout. */
  batchBudgetMs: number;
  /**
   * Design A: when true, a fraud call slower than fraudFastTimeoutMs does not hold the
   * batch. The event is written in order as 'pending' and settled by the settle worker.
   */
  pendingOnSlow: boolean;
  /** Settle worker: how often it looks for pending rows, and how many it takes per pass. */
  settleIntervalMs: number;
  settleBatchSize: number;
  settleConcurrency: number;
  settleFraudTimeoutMs: number;
  /** How long a worker holds a pending row before another worker may take it. */
  settleLeaseMs: number;
  /** Pending rows older than this are reversed instead of waiting for fraud. */
  pendingMaxAgeMs: number;
  fraudConcurrency: number;
  applyConcurrency: number;
  sessionTimeoutMs: number;
  heartbeatIntervalMs: number;
  metricsPort: number;
  gatewayPort: number;
  gatewayMetricsPort: number;
  logLevel: string;
}

const env = process.env;

export function loadConfig(overrides: Partial<ServiceConfig> = {}): ServiceConfig {
  const topic = overrides.topic ?? env.KAFKA_TOPIC ?? 'payments.events';
  const design = (overrides.design ?? env.DESIGN ?? 'A').toUpperCase();
  if (design !== 'A' && design !== 'B') throw new Error(`DESIGN must be A or B, got ${design}`);

  const cfg: ServiceConfig = {
    kafkaBrokers: (env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    topic,
    retryTopic: env.KAFKA_RETRY_TOPIC ?? `${topic}.retry`,
    dlqTopic: env.KAFKA_DLQ_TOPIC ?? `${topic}.dlq`,
    groupId: env.KAFKA_GROUP_ID ?? 'ingest-svc',
    databaseUrl: env.DATABASE_URL ?? 'postgres://ledger:ledger@localhost:5433/ledger',
    redisUrl: env.REDIS_URL ?? 'redis://localhost:6379',
    fraudUrl: env.FRAUD_URL ?? 'http://localhost:8081/check',
    hotAccount: env.HOT_ACCOUNT ?? 'merchant-001',
    fraudTimeoutMs: Number(env.FRAUD_TIMEOUT_MS ?? 6000),
    fraudFastTimeoutMs: Number(env.FRAUD_FAST_TIMEOUT_MS ?? 100),
    batchBudgetMs: Number(env.BATCH_BUDGET_MS ?? 15000),
    pendingOnSlow: (env.PENDING_ON_SLOW ?? 'true') !== 'false',
    settleIntervalMs: Number(env.SETTLE_INTERVAL_MS ?? 1000),
    settleBatchSize: Number(env.SETTLE_BATCH_SIZE ?? 500),
    settleConcurrency: Number(env.SETTLE_CONCURRENCY ?? 256),
    settleFraudTimeoutMs: Number(env.SETTLE_FRAUD_TIMEOUT_MS ?? 8000),
    settleLeaseMs: Number(env.SETTLE_LEASE_MS ?? 60000),
    pendingMaxAgeMs: Number(env.PENDING_MAX_AGE_MS ?? 600000),
    fraudConcurrency: Number(env.FRAUD_CONCURRENCY ?? 256),
    applyConcurrency: Number(env.APPLY_CONCURRENCY ?? 16),
    sessionTimeoutMs: Number(env.SESSION_TIMEOUT_MS ?? 30000),
    heartbeatIntervalMs: Number(env.HEARTBEAT_INTERVAL_MS ?? 3000),
    metricsPort: Number(env.METRICS_PORT ?? 9464),
    gatewayPort: Number(env.GATEWAY_PORT ?? 8080),
    gatewayMetricsPort: Number(env.GATEWAY_METRICS_PORT ?? 9465),
    logLevel: env.LOG_LEVEL ?? 'info',
    ...overrides,
    design,
  } as ServiceConfig;

  if (cfg.batchBudgetMs >= cfg.sessionTimeoutMs) {
    throw new Error('BATCH_BUDGET_MS must be lower than SESSION_TIMEOUT_MS');
  }
  return cfg;
}

/** Kept for the gateway, which only needs static settings. */
export const config = loadConfig();
