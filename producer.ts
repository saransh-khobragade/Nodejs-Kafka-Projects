import { kafka } from './config/kafka.config';
import type { Producer } from 'kafkajs';
import { createServer } from 'http';
import {
  register,
  messagesProducedTotal,
  messagesProducedErrorsTotal,
  messageProduceDuration,
  producerConnectionStatus,
  producerRequestDuration,
  bytesProducedTotal,
} from './src/metrics';
const TOPIC_NAME = 'demo-topic';
const METRICS_PORT = 9094;

function startMetricsServer(): void {
  const server = createServer(async (req, res) => {
    if (req.url === '/metrics') {
      res.setHeader('Content-Type', register.contentType);
      res.end(await register.metrics());
    } else {
      res.statusCode = 404;
      res.end('Not found');
    }
  });
  server.listen(METRICS_PORT, () => {
    console.log(`Metrics server: http://localhost:${METRICS_PORT}/metrics`);
  });
}

async function createProducer(): Promise<Producer> {
  const producer = kafka.producer();

  producer.on(producer.events.CONNECT, () => producerConnectionStatus.set(1));
  producer.on(producer.events.DISCONNECT, () => producerConnectionStatus.set(0));
  producer.on(producer.events.REQUEST, (e) => {
    const { duration, apiName } = e.payload;
    producerRequestDuration
      .labels({ api_name: apiName ?? 'unknown' })
      .observe(duration / 1000);
  });

  await producer.connect();
  producerConnectionStatus.set(1);
  console.log('Producer connected successfully');
  return producer;
}

async function sendMessage(
  producer: Producer,
  topic: string,
  messages: (string | object)[]
): Promise<void> {
  const end = messageProduceDuration.labels({ topic }).startTimer();
  try {
    const serialized = messages.map((msg) =>
      typeof msg === 'string' ? msg : JSON.stringify(msg)
    );
    const totalBytes = serialized.reduce((sum, s) => sum + Buffer.byteLength(s, 'utf8'), 0);

    await producer.send({
      topic,
      messages: serialized.map((value) => ({
        value,
        timestamp: Date.now().toString(),
      })),
    });

    messagesProducedTotal.labels({ topic }).inc(messages.length);
    bytesProducedTotal.labels({ topic }).inc(totalBytes);
    console.log(`Message sent successfully to topic: ${topic}`);
  } catch (error) {
    messagesProducedErrorsTotal.labels({ topic }).inc();
    console.error('Error sending message:', error);
  } finally {
    end();
  }
}

async function main(): Promise<void> {
  startMetricsServer();

  const producer = await createProducer();

  const messages = [
    {
      id: 1,
      message: 'Hello from Kafka Producer!',
      timestamp: new Date().toISOString(),
    },
    {
      id: 2,
      message: 'This is a demo message',
      timestamp: new Date().toISOString(),
    },
    {
      id: 3,
      message: 'Kafka is working!',
      timestamp: new Date().toISOString(),
    },
  ];

  console.log('\nSending messages...\n');

  for (const msg of messages) {
    await sendMessage(producer, TOPIC_NAME, [msg]);
    await new Promise((resolve) => setTimeout(resolve, 1000));
  }

  await producer.disconnect();
  producerConnectionStatus.set(0);
  console.log('\nProducer disconnected.');
  console.log('Metrics at http://localhost:9094/metrics - Press Ctrl+C to exit.');
}

process.on('SIGINT', async () => {
  console.log('\nShutting down producer...');
  process.exit(0);
});

main().catch(console.error);
