import {
  Registry,
  Counter,
  Histogram,
  Gauge,
  collectDefaultMetrics,
} from 'prom-client';

export const register = new Registry();

// Producer metrics
export const messagesProducedTotal = new Counter({
  name: 'kafka_messages_produced_total',
  help: 'Total number of messages produced',
  labelNames: ['topic'],
  registers: [register],
});

export const messagesProducedErrorsTotal = new Counter({
  name: 'kafka_messages_produced_errors_total',
  help: 'Total number of failed message produces',
  labelNames: ['topic'],
  registers: [register],
});

export const messageProduceDuration = new Histogram({
  name: 'kafka_message_produce_seconds',
  help: 'Time spent producing messages to Kafka',
  labelNames: ['topic'],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [register],
});

export const producerConnectionStatus = new Gauge({
  name: 'kafka_producer_connected',
  help: 'Producer connection status (1=connected, 0=disconnected)',
  registers: [register],
});

export const producerRequestDuration = new Histogram({
  name: 'kafka_producer_request_seconds',
  help: 'Producer request duration to broker',
  labelNames: ['api_name'],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [register],
});

// Consumer metrics
export const messagesConsumedTotal = new Counter({
  name: 'kafka_messages_consumed_total',
  help: 'Total number of messages consumed',
  labelNames: ['topic', 'partition'],
  registers: [register],
});

export const messagesConsumedErrorsTotal = new Counter({
  name: 'kafka_messages_consumed_errors_total',
  help: 'Total number of message processing errors',
  labelNames: ['topic', 'partition'],
  registers: [register],
});

export const messageProcessingDuration = new Histogram({
  name: 'kafka_message_processing_seconds',
  help: 'Time spent processing each message',
  labelNames: ['topic'],
  buckets: [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1],
  registers: [register],
});

export const consumerLag = new Gauge({
  name: 'kafka_consumer_lag',
  help: 'Consumer offset lag (messages behind high watermark)',
  labelNames: ['topic', 'partition', 'group_id'],
  registers: [register],
});

export const consumerBatchSize = new Histogram({
  name: 'kafka_consumer_batch_size',
  help: 'Number of messages per consumer batch',
  labelNames: ['topic', 'partition'],
  buckets: [1, 2, 5, 10, 25, 50, 100],
  registers: [register],
});

export const consumerConnectionStatus = new Gauge({
  name: 'kafka_consumer_connected',
  help: 'Consumer connection status (1=connected, 0=disconnected)',
  registers: [register],
});

export const consumerBatchProcessDuration = new Histogram({
  name: 'kafka_consumer_batch_process_seconds',
  help: 'Time spent processing each batch',
  labelNames: ['topic', 'partition'],
  buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [register],
});

// Bytes metrics (optional, for throughput analysis)
export const bytesProducedTotal = new Counter({
  name: 'kafka_bytes_produced_total',
  help: 'Total bytes produced',
  labelNames: ['topic'],
  registers: [register],
});

export const bytesConsumedTotal = new Counter({
  name: 'kafka_bytes_consumed_total',
  help: 'Total bytes consumed',
  labelNames: ['topic', 'partition'],
  registers: [register],
});

collectDefaultMetrics({ register });
