# Telecom Event-Driven Pipeline

A complete event-driven architecture for telecom applications using Kafka, Apache Flink, and Spring Boot running on Docker.

## 🏗️ Architecture Overview

```
Spring Boot Producer → Kafka Cluster (3 Brokers) → Apache Flink → Spring Boot Consumers
                                                        ↓
                                            Window Aggregation
                                            Anomaly Detection
                                                        ↓
                                        processed-events, fraud-alerts
```

### Components

- **Telecom Producer**: Spring Boot service that generates telecom events
- **Kafka Cluster**: 3-broker cluster with replication factor 2
- **Flink Processor**: Stream processor for windowing and anomaly detection
- **Billing Consumer**: Processes events for billing
- **Analytics Consumer**: Aggregates metrics and analytics
- **Fraud Consumer**: Detects and alerts on fraudulent patterns

## 📋 Prerequisites

- Docker Desktop (v4.x+)
- JDK 21
- Maven 3.8+
- Git

## 🚀 Quick Start

### 1. Start Docker Infrastructure

```bash
cd telecom-pipeline
docker-compose up -d
```

Wait for all services to be healthy:
```bash
docker-compose ps
```

Expected: All services should show "healthy" or "running"

### 2. Build All Services

```bash
# Build common model (required first)
cd common-model
mvn clean install
cd ..

# Build each service
cd telecom-producer && mvn clean install && cd ..
cd billing-consumer && mvn clean install && cd ..
cd analytics-consumer && mvn clean install && cd ..
cd fraud-consumer && mvn clean install && cd ..
cd flink-processor && mvn clean install && cd ..
```

### 3. Start Services (in separate terminals)

**Terminal 1 - Billing Consumer:**
```bash
cd billing-consumer
mvn spring-boot:run
```

**Terminal 2 - Analytics Consumer:**
```bash
cd analytics-consumer
mvn spring-boot:run
```

**Terminal 3 - Fraud Consumer:**
```bash
cd fraud-consumer
mvn spring-boot:run
```

**Terminal 4 - Flink Processor:**
```bash
cd flink-processor
mvn exec:java -Dexec.mainClass="com.telecom.flink.TelecomEventProcessor"
```

**Terminal 5 - Telecom Producer:**
```bash
cd telecom-producer
mvn spring-boot:run
```

## 📊 Testing the Pipeline

### 1. Verify Kafka Topics

```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-topics --bootstrap-server kafka-broker-1:29092 --list
```

Expected output:
```
telecom-events
processed-events
fraud-alerts
```

### 2. Produce Events

```bash
# Single event
curl -X POST http://localhost:8080/api/producer/single

# Batch (10 events)
curl -X POST http://localhost:8080/api/producer/batch?count=10

# High-frequency pattern (20 events for fraud detection)
curl -X POST http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_1234&count=20
```

### 3. Monitor Logs

**Check Producer:**
```bash
# Events being sent
curl http://localhost:8080/api/producer/health
```

**Check Billing Service:**
```bash
# Logs should show billing calculations
# Look for "Billing calculated for subscriber"
```

**Check Analytics Service:**
```bash
# Logs should show aggregated metrics
# Look for "Analytics Service received event"
```

**Check Fraud Service:**
```bash
# Logs should show alerts with high risk scores
# Look for "FRAUD ALERT DETECTED"
```

### 4. Test High-Frequency Fraud Detection

```bash
# Send 20+ high-frequency events to trigger fraud alert
curl -X POST "http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_1234&count=25"
```

Watch fraud consumer logs for alert (should appear within 1 minute depending on window).

## 🔍 Verify Data Flow

### 1. Check Kafka Messages

```bash
# Consumer for telecom-events
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic telecom-events \
  --from-beginning \
  --max-messages 5

# Consumer for processed-events  
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic processed-events \
  --from-beginning \
  --max-messages 5

# Consumer for fraud-alerts
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic fraud-alerts \
  --from-beginning \
  --max-messages 5
```

## 🛡️ Fault Tolerance Testing

### Test 1: Stop One Broker

```bash
docker-compose stop kafka-broker-2
```

Continue sending events:
```bash
curl -X POST http://localhost:8080/api/producer/batch?count=5
```

Broker should be automatically handled by remaining brokers due to replication.

Resume broker:
```bash
docker-compose start kafka-broker-2
```

### Test 2: Stop Flink and Restart

```bash
# Kill Flink Job Manager
docker exec telecom-pipeline-flink-jobmanager-1 pkill -f TelecomEventProcessor

# Restart it
cd flink-processor && mvn exec:java -Dexec.mainClass="com.telecom.flink.TelecomEventProcessor"
```

Processing should resume from last committed offset.

## 📈 Performance Tuning

### Kafka Configuration
- **Replication Factor**: 2 (set in docker-compose.yml)
- **Heap Size**: 512MB per broker
- **Parallelism**: 3 partitions

### Flink Configuration
- **JobManager Heap**: 512MB
- **TaskManager Heap**: 512MB
- **Task Slots**: 2 per TaskManager
- **Window Size**: 5 minutes

### Spring Boot Optimization
- **JVM Options**: `-Xms256m -Xmx512m`
- **Kafka Consumer**: batch.size=16384, linger.ms=10

## 📝 Event Schema

### TelecomEvent
```json
{
  "subscriberId": "SUB_1234",
  "deviceId": "DEV_ABC123",
  "eventType": "CALL",
  "timestamp": 1234567890000,
  "location": "NYC",
  "usage": 300,
  "eventId": "SUB_1234-DEV_ABC123-1234567890000"
}
```

### ProcessedEvent
```json
{
  "subscriberId": "SUB_1234",
  "totalUsage": 5000,
  "eventCount": 15,
  "windowStart": 1234567800000,
  "windowEnd": 1234568700000,
  "averageUsage": 333.33,
  "processedAt": 1234568800000
}
```

### FraudAlert
```json
{
  "subscriberId": "SUB_1234",
  "alertType": "HIGH_FREQUENCY",
  "riskScore": 0.95,
  "eventCount": 75,
  "totalUsage": 10000,
  "windowStart": 1234567800000,
  "windowEnd": 1234568700000,
  "alertGeneratedAt": 1234568900000,
  "description": "High frequency events detected: 75 events in window"
}
```

## 🚨 Troubleshooting

### Topics Not Created
```bash
# Check if kafka-init service ran
docker logs telecom-pipeline-kafka-init-1

# Manually create topics
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-topics \
  --create --topic telecom-events \
  --partitions 3 --replication-factor 2 \
  --bootstrap-server kafka-broker-1:29092
```

### Producer Not Sending Events
```bash
# Check producer logs
curl http://localhost:8080/api/producer/health

# Ensure Kafka cluster is up
docker-compose ps
```

### Consumer Not Receiving
```bash
# Check consumer group status
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-consumer-groups \
  --bootstrap-server kafka-broker-1:29092 \
  --group billing-consumer-group \
  --describe
```

### Flink Job Not Processing
```bash
# Check Flink UI: http://localhost:8081
# Check Flink logs
docker logs telecom-pipeline-flink-jobmanager-1
docker logs telecom-pipeline-flink-taskmanager-1-1
```

## 🧹 Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes
docker-compose down -v

# Remove all Docker images (optional)
docker rmi flink:1.17.1-scala_2.12 confluentinc/cp-kafka:7.5.0 confluentinc/cp-zookeeper:7.5.0
```

## 📚 Additional Resources

- Kafka Documentation: https://kafka.apache.org/documentation/
- Flink Documentation: https://flink.apache.org/
- Spring Boot Kafka: https://spring.io/projects/spring-kafka
- Docker Compose: https://docs.docker.com/compose/

## 📄 License

MIT
