# Kafka Concepts PoC - Before & After

Proof of Concept implementations demonstrating 6 critical Kafka scenarios from [Kafka Concepts Every Architect Must Master](https://blog.stackademic.com/kafka-concepts-every-architect-must-master-31c46f3e4b50).

Each scenario has a **BEFORE** (problematic/anti-pattern) and **AFTER** (fixed/best practice) implementation using [KafkaJS](https://kafka.js.org/).

## Scenarios

| # | Scenario | Before (Problem) | After (Fix) |
|---|----------|------------------|-------------|
| 1 | **Producer Acknowledgment Modes** | `acks=1`, no idempotence → message loss | `acks=all` + idempotent → guaranteed durability |
| 2 | **Offset Commit Modes** | auto-commit → offset committed before processing | manual `commitSync()` after successful processing |
| 3 | **Partitioning & Consumer Scaling** | consumers > partitions → idle wasted resources | consumers = partitions + partition key ordering |
| 4 | **Rebalances** | crash + auto-commit → duplicate processing | manual commit + idempotency + sticky assignor |
| 5 | **Multiple Producers/Consumers** | 2 consumer groups → same DB → duplicates | shared consumer group → exactly-once processing |
| 6 | **Exactly-Once Semantics** | no transactions → partial batches | transactional read-process-write → atomic |

## Prerequisites

- Node.js 18+
- Apache Kafka broker running (default: `localhost:9092`)

## Quick Start

### 1. Start Kafka

**Option A: Docker Compose (Recommended)**

Create `docker-compose.yml`:

```yaml
services:
  kafka:
    image: apache/kafka:3.7.0
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
```

```bash
docker compose up -d
```

**Option B: Docker Run**

```bash
docker run -d \
  --name kafka \
  -p 9092:9092 \
  -e KAFKA_NODE_ID=1 \
  -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
  -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
  apache/kafka:3.7.0
```

**Verify Kafka is running:**

```bash
docker ps | grep kafka
```

### 2. Install Dependencies

```bash
npm install
```

### 3. Run Scenarios

#### Method A: Individual CLI Scripts

```bash
# Scenario 1: Producer Acknowledgment Modes
npm run scenario:1:before
npm run scenario:1:after

# Scenario 2: Offset Commit Modes
npm run scenario:2:before
npm run scenario:2:after

# Scenario 3: Partitioning & Consumer Scaling
npm run scenario:3:before
npm run scenario:3:after

# Scenario 4: Rebalances
npm run scenario:4:before
npm run scenario:4:after

# Scenario 5: Multiple Producers/Consumers
npm run scenario:5:before
npm run scenario:5:after

# Scenario 6: Exactly-Once Semantics
npm run scenario:6:before
npm run scenario:6:after
```

#### Method B: Batch Runner

```bash
# Run ALL "before" implementations (demonstrates problems)
npm run all:before

# Run ALL "after" implementations (demonstrates fixes)
npm run all:after

# Run ALL scenarios (before then after)
npm run all
```

#### Method C: Interactive API Server

```bash
npm start
```

Server runs on `http://localhost:3000`

**API Endpoints:**

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/api/scenarios` | List all scenarios |
| `POST` | `/api/scenarios/:id/:version` | Run a scenario (`before` or `after`) |
| `GET` | `/api/scenarios/:id` | Get scenario status and output |
| `POST` | `/api/cleanup` | Delete all POC topics |
| `GET` | `/api/health` | Kafka connection health check |

**Example usage:**

```bash
# List all scenarios
curl http://localhost:3000/api/scenarios

# Run scenario 1 (after)
curl -X POST http://localhost:3000/api/scenarios/01-producer-acks/after

# Check status
curl http://localhost:3000/api/scenarios/01-producer-acks

# Health check
curl http://localhost:3000/api/health

# Cleanup all POC topics
curl -X POST http://localhost:3000/api/cleanup
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BROKERS` | `localhost:9092` | Comma-separated Kafka broker addresses |
| `CLIENT_ID` | `kafka-scenarios-poc` | Kafka client identifier |
| `PORT` | `3000` | Express server port |

**Override brokers:**

```bash
KAFKA_BROKERS=kafka-1:9092,kafka-2:9092 npm run scenario:1:after
```

## Project Structure

```
kafka-scenarios/
├── config/
│   └── kafka.js              # Kafka client configuration
├── utils/
│   └── helpers.js            # Shared utilities (topics, delays, etc.)
├── scenarios/
│   ├── 01-producer-acks/
│   │   ├── before.js         # acks=1, no idempotence
│   │   └── after.js          # acks=all + idempotent
│   ├── 02-offset-commit/
│   │   ├── before.js         # auto-commit
│   │   └── after.js          # manual commitSync
│   ├── 03-partitioning-scaling/
│   │   ├── before.js         # consumers > partitions
│   │   └── after.js          # consumers = partitions
│   ├── 04-rebalances/
│   │   ├── before.js         # crash + auto-commit
│   │   └── after.js          # manual + idempotency
│   ├── 05-multi-producers-consumers/
│   │   ├── before.js         # 2 consumer groups → same DB
│   │   └── after.js          # shared consumer group
│   └── 06-exactly-once/
│       ├── before.js         # no transactions
│       └── after.js          # transactional EOS
├── server.js                 # Express API server
├── run-all.js                # Batch CLI runner
├── package.json
├── README.md
└── DIAGRAMS.md               # Mermaid diagrams for all scenarios
```

## Troubleshooting

### Kafka connection refused

```bash
# Check if Kafka is running
docker ps | grep kafka

# Check logs
docker logs kafka
```

### Topic already exists

```bash
# Clean up all POC topics via API
curl -X POST http://localhost:3000/api/cleanup

# Or via CLI
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic '.*-before'
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic '.*-after'
```

### Consumer group issues

```bash
# List consumer groups
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Describe a specific group
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group fraud-engine-before

# Reset offsets
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group fraud-engine-before --reset-offsets --to-earliest --topic fraud-detection-before --execute
```

## Key Takeaways

1. **Always use `acks=all` + idempotence for critical data** (payments, orders)
2. **Disable auto-commit** and use manual `commitSync()` after processing
3. **Match consumer count to partition count** — extra consumers are idle
4. **Implement idempotency in consumers** to handle rebalance duplicates
5. **Use shared consumer groups** for single logical processing across regions
6. **Use transactions** for ETL flows requiring exactly-once semantics
