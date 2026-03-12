# Kafka Demo - Node.js

Kafka demo using Node.js, TypeScript, KafkaJS, and Docker Compose.

## Prerequisites

- Docker & Docker Compose
- Node.js 14+

## Setup

```bash
yarn install
docker-compose up -d
```

Wait ~15s for Kafka to start (Zookeeper: 2181, Kafka: 9092).

## Usage

```bash
# Terminal 1 - Consumer
yarn start:consumer

# Terminal 2 - Producer
yarn start:producer
```

Dev mode (auto-reload): `yarn dev:consumer` / `yarn dev:producer`
