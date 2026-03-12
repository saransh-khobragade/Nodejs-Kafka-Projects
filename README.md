# Kafka Demo - Node.js

Kafka demo using Node.js, TypeScript, KafkaJS, Prometheus, and Grafana.

## Prerequisites

- Docker & Docker Compose
- Node.js 14+
- Yarn

## Setup

```bash
yarn install
docker-compose up -d
```

Wait ~15s for Kafka to be ready.

## Usage

```bash
# Terminal 1 - Consumer
yarn start:consumer

# Terminal 2 - Producer
yarn start:producer
```

Dev mode (auto-reload): `yarn dev:consumer` / `yarn dev:producer`

## Metrics & Dashboard

Consumer exposes metrics on `:9093`, producer on `:9094`. Prometheus scrapes both.

| Service   | URL                     |
|-----------|-------------------------|
| Grafana   | http://localhost:3000   |
| Prometheus| http://localhost:9090    |

Login: admin/admin. Go to **Dashboards** → **Kafka** → **Kafka Demo Metrics**. If the dashboard doesn't appear, restart Grafana: `docker-compose restart grafana`.

## Ports

| Port | Service    |
|------|------------|
| 2181 | Zookeeper  |
| 9092 | Kafka      |
| 9090 | Prometheus |
| 9093 | Consumer metrics |
| 9094 | Producer metrics |
| 3000 | Grafana    |
