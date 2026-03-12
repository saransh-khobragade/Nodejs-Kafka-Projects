import { kafka } from './config/kafka.config';
import type { Consumer } from 'kafkajs';
import { startMetricsServer } from './src/metrics-server';
import {
  messagesConsumedTotal,
  messagesConsumedErrorsTotal,
  messageProcessingDuration,
  consumerLag,
  consumerBatchSize,
  consumerConnectionStatus,
  consumerBatchProcessDuration,
  bytesConsumedTotal,
} from './src/metrics';

const TOPIC_NAME = 'demo-topic';
const GROUP_ID = 'demo-consumer-group';
const METRICS_PORT = 9093;

async function createConsumer(): Promise<Consumer> {
  const consumer = kafka.consumer({ groupId: GROUP_ID });

  consumer.on(consumer.events.CONNECT, () => consumerConnectionStatus.set(1));
  consumer.on(consumer.events.DISCONNECT, () => consumerConnectionStatus.set(0));
  consumer.on(consumer.events.START_BATCH_PROCESS, (e) => {
    const { topic, partition, offsetLag } = e.payload;
    consumerLag
      .labels({ topic, partition: String(partition), group_id: GROUP_ID })
      .set(parseInt(offsetLag, 10));
    consumerBatchSize
      .labels({ topic, partition: String(partition) })
      .observe(e.payload.batchSize);
  });
  consumer.on(consumer.events.END_BATCH_PROCESS, (e) => {
    const { topic, partition, duration } = e.payload;
    consumerBatchProcessDuration
      .labels({ topic, partition: String(partition) })
      .observe(duration / 1000);
  });

  await consumer.connect();
  consumerConnectionStatus.set(1);
  console.log('Consumer connected successfully');
  return consumer;
}

async function subscribeAndConsume(
  consumer: Consumer,
  topic: string
): Promise<void> {
  await consumer.subscribe({ topic, fromBeginning: true });
  console.log(`Subscribed to topic: ${topic}\n`);
  console.log('Waiting for messages...\n');

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const end = messageProcessingDuration.labels({ topic }).startTimer();

      try {
        const value = message.value?.toString() ?? '';
        const timestamp = message.timestamp;
        const bytes = message.value?.length ?? 0;

        messagesConsumedTotal
          .labels({ topic, partition: String(partition) })
          .inc();
        bytesConsumedTotal
          .labels({ topic, partition: String(partition) })
          .inc(bytes);

        console.log(`[${new Date(parseInt(timestamp)).toISOString()}]`);
        console.log(`Topic: ${topic}`);
        console.log(`Partition: ${partition}`);
        console.log(`Offset: ${message.offset}`);
        console.log(`Message: ${value}`);
        console.log('---\n');
      } catch (error) {
        messagesConsumedErrorsTotal
          .labels({ topic, partition: String(partition) })
          .inc();
        console.error('Error processing message:', error);
      } finally {
        end();
      }
    },
  });
}

async function main(): Promise<void> {
  startMetricsServer(METRICS_PORT);

  const consumer = await createConsumer();

  try {
    await subscribeAndConsume(consumer, TOPIC_NAME);
  } catch (error) {
    console.error('Error in consumer:', error);
    await consumer.disconnect();
  }
}

process.on('SIGINT', async () => {
  console.log('\nShutting down consumer...');
  process.exit(0);
});

main().catch(console.error);
