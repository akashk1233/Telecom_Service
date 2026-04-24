# Architecture & Design Documentation

## System Overview

The Telecom Event-Driven Pipeline is a distributed system designed to process real-time telecom events with fault tolerance, scalability, and real-time analytics.

## Architecture Diagram

```
┌─────────────────────────────────────────────────────────────────────────┐
│                     TELECOM EVENT PIPELINE ARCHITECTURE                  │
└─────────────────────────────────────────────────────────────────────────┘

                          ┌──────────────────┐
                          │  Event Generator │
                          │ (REST Endpoints) │
                          └────────┬─────────┘
                                   │
                                   ▼
                    ┌──────────────────────────┐
                    │  Telecom Producer (SB)   │
                    │  - Event Validation      │
                    │  - KafkaTemplate         │
                    │  - Async Publishing      │
                    └────────────┬─────────────┘
                                 │
                    ┌────────────▼────────────┐
                    │   KAFKA CLUSTER (3x)    │
                    │  ┌──────────────────┐   │
                    │  │  Zookeeper (1x)  │   │
                    │  └──────────────────┘   │
                    │  ┌──────────────────┐   │
                    │  │  Broker 1        │   │
                    │  │  Broker 2        │   │
                    │  │  Broker 3        │   │
                    │  │ RF=2, Part=3     │   │
                    │  └──────────────────┘   │
                    └────────┬────────────────┘
                             │
        ┌────────────────────┼────────────────────┐
        │                    │                    │
        ▼                    ▼                    ▼
   Topic:             Topic:              Topic:
   telecom-events     processed-events    fraud-alerts
        │                    │                    │
        │                    │                    │
        ▼                    ▼                    ▼
   ┌─────────────────────────────────────────────┐
   │       APACHE FLINK STREAM PROCESSOR         │
   │  ┌─────────────────────────────────────┐   │
   │  │  Source (KafkaSource)               │   │
   │  │  - Reads telecom-events             │   │
   │  │  - Deserializes TelecomEvent        │   │
   │  │  - Assigns timestamps/watermarks    │   │
   │  └────────────────┬────────────────────┘   │
   │                   │                         │
   │                   ▼                         │
   │  ┌─────────────────────────────────────┐   │
   │  │  Stream Processing (5-min windows)  │   │
   │  │  - KeyBy(subscriberId)              │   │
   │  │  - TumblingWindow(5min, EventTime)  │   │
   │  │  - Aggregate(totalUsage, count)     │   │
   │  │  - WindowFunction                   │   │
   │  └────────────────┬────────────────────┘   │
   │                   │                         │
   │        ┌──────────┴──────────┐              │
   │        │                     │              │
   │        ▼                     ▼              │
   │  ┌──────────────┐    ┌──────────────────┐  │
   │  │ Processed    │    │ Fraud Detection  │  │
   │  │ Events       │    │ Filter           │  │
   │  │              │    │ - eventCount>50  │  │
   │  │              │    │ - avgUsage>200   │  │
   │  └──────┬───────┘    └────────┬─────────┘  │
   │         │                     │             │
   │         ▼                     ▼             │
   │  ┌──────────────┐    ┌──────────────────┐  │
   │  │Sink(Kafka)   │    │ Map->FraudAlert  │  │
   │  │processed-    │    │ Sink(Kafka)      │  │
   │  │events        │    │ fraud-alerts     │  │
   │  └──────────────┘    └────────┬─────────┘  │
   │                               │             │
   └───────────────────────────────┼─────────────┘
                                   │
        ┌──────────────────────────┼──────────────────────────┐
        │                          │                          │
        ▼                          ▼                          ▼
   ┌─────────────┐        ┌─────────────────┐       ┌──────────────┐
   │   BILLING   │        │   ANALYTICS     │       │    FRAUD     │
   │  CONSUMER   │        │   CONSUMER      │       │   CONSUMER   │
   │ (Spring BT) │        │  (Spring BT)    │       │ (Spring BT)  │
   │             │        │                 │       │              │
   │ Listeners:  │        │ Listeners:      │       │ Listeners:   │
   │ - Process   │        │ - Aggregate     │       │ - Detect     │
   │   events    │        │   metrics       │       │   fraud      │
   │ - Calculate │        │ - Store stats   │       │ - Alert      │
   │   charges   │        │ - Compute avg   │       │ - Block user │
   │ - Persist   │        │ - Report ready  │       │ - Notify sup │
   │   to DB     │        │                 │       │              │
   │             │        │                 │       │              │
   │ Port: 8081  │        │ Port: 8082      │       │ Port: 8083   │
   └─────────────┘        └─────────────────┘       └──────────────┘

        REST APIs for monitoring/reporting
```

## Component Details

### 1. Telecom Producer Service
**Technology**: Spring Boot 3.2 + Spring Kafka

**Responsibilities**:
- Generate synthetic telecom events
- Validate events before sending
- Support batch and high-frequency patterns
- Provide REST endpoints for event triggering
- Handle publishing errors with retries

**Key Classes**:
- `TelecomProducerApplication`: Main Spring Boot app
- `EventProducerService`: Business logic for event generation
- `EventProducerController`: REST API endpoints
- `KafkaProducerConfig`: Kafka template configuration

**Event Structure**:
```java
TelecomEvent {
  subscriberId: String     // Subscriber identifier
  deviceId: String         // Device identifier
  eventType: String        // CALL, SMS, or DATA
  timestamp: long          // Event timestamp (ms)
  location: String         // Event location
  usage: long              // Duration (sec) or data (MB)
  eventId: String          // Unique event ID
}
```

### 2. Kafka Cluster
**Technology**: Confluent Kafka 7.5.0

**Configuration**:
- **Brokers**: 3 nodes (kraft-free setup with Zookeeper)
- **Replication Factor**: 2 (for fault tolerance)
- **Partitions**: 3 per topic (for parallelism)
- **Network**: Docker bridge network (telecom-net)

**Topics**:
| Topic | Purpose | Partitions | RF |
|-------|---------|------------|-----|
| telecom-events | Raw telemetry events | 3 | 2 |
| processed-events | Windowed aggregations | 3 | 2 |
| fraud-alerts | Anomaly notifications | 3 | 2 |

**Advertised Listeners**:
- Internal (Docker): `PLAINTEXT://kafka-broker-X:29092`
- External (Host): `PLAINTEXT_HOST://kafka-broker-X:909X`

**Memory**: 512MB per broker (JVM heap)

### 3. Apache Flink Processor
**Technology**: Apache Flink 1.17.1 (Scala 2.12)

**Architecture**:
- **Parallelism**: 2 (can be tuned)
- **JobManager**: 512MB heap
- **TaskManager**: 2 instances with 512MB heap each, 2 slots each
- **Total Capacity**: 4 parallel tasks

**Processing Pipeline**:

```
Source (KafkaSource)
    ↓
[Deserialize TelecomEvent]
    ↓
[Assign Event Time + Watermarks]
    ↓
[KeyBy(subscriberId)]
    ↓
[Window(5-minute tumbling)]
    ↓
[Aggregate(totalUsage, maxUsage, count)]
    ↓
    ├─→ [ProcessedEvents] → Kafka sink
    │
    └─→ [Fraud Detection Filter]
        ├─ eventCount > 50 (high frequency)
        ├─ averageUsage > 200 (unusual pattern)
        ↓
        [Map to FraudAlert]
        ↓
        [Kafka Sink]
```

**Key Classes**:
- `TelecomEventProcessor`: Main job class
- `TelecomEventDeserializer`: Custom deserializer
- `EventAggregateFunction`: Windowed aggregation logic
- `ProcessedEventSerializer`: Output serialization
- `FraudAlertSerializer`: Alert serialization

**Performance**:
- Window Size: 5 minutes (event time)
- State Backend: Default (in-memory)
- Checkpoint: Disabled (production would use RocksDB)

### 4. Billing Consumer Service
**Technology**: Spring Boot 3.2 + Spring Kafka

**Responsibilities**:
- Listen to `processed-events` topic
- Calculate billable amounts
- Accumulate subscriber charges
- Persist billing data

**Consumer Group**: `billing-consumer-group`
**Port**: 8081

**Logic**:
- Billing Rate: 10 cents per usage unit
- Aggregates by subscriber
- Maintains running total

### 5. Analytics Consumer Service
**Technology**: Spring Boot 3.2 + Spring Kafka

**Responsibilities**:
- Listen to `processed-events` topic
- Aggregate system-wide metrics
- Track subscriber behavior
- Provide reporting endpoints

**Consumer Group**: `analytics-consumer-group`
**Port**: 8082

**Metrics Tracked**:
- Total events processed
- Unique subscribers
- Total system usage
- Average usage per subscriber
- Per-subscriber metrics

### 6. Fraud Consumer Service
**Technology**: Spring Boot 3.2 + Spring Kafka

**Responsibilities**:
- Listen to `fraud-alerts` topic
- Detect and alert on fraudulent patterns
- Block high-risk subscribers
- Notify support teams

**Consumer Group**: `fraud-consumer-group`
**Port**: 8083

**Alert Thresholds**:
- **HIGH_FREQUENCY**: 50+ events in 5-minute window
- **UNUSUAL_USAGE**: Average usage > 200 units
- **Risk Score**: 0.0 - 1.0 (calculated by Flink)

## Data Flow

### End-to-End Event Journey

```
1. Producer generates TelecomEvent
   ↓
2. Event serialized to JSON
   ↓
3. Published to telecom-events topic (partitioned by subscriberId)
   ↓
4. Flink reads from topic (3 parallel source instances)
   ↓
5. Events deserialized and timestamped
   ↓
6. Grouped by subscriber (keyBy)
   ↓
7. Windowed into 5-minute buckets (event time)
   ↓
8. Aggregated: totalUsage, eventCount
   ↓
9. Windows complete, emit results
   ↓
10. Two outputs:
    a) ProcessedEvent → processed-events topic
    b) FraudAlert (if threshold met) → fraud-alerts topic
    ↓
11. Consumers read from respective topics:
    - Billing processes for charges
    - Analytics aggregates metrics
    - Fraud alerts on anomalies
```

## Fault Tolerance

### Kafka Replication
- **Replication Factor**: 2
- **In-Sync Replicas**: Minimum 2 for writes
- **Broker Failure**: System continues with remaining brokers
- **Data Loss**: No data loss if at least 1 replica survives

### Flink Checkpointing
- **Checkpoint Interval**: Not enabled by default
- **For Production**: Enable RocksDB state backend with 60s checkpoints
- **Consumer Offset**: Committed after processing

### Consumer Offset Management
- **Default Offset**: Earliest (start from beginning)
- **Consumer Groups**: Track offset per group
- **Failure Recovery**: Restart from last committed offset

## Performance Considerations

### Throughput

| Component | Throughput |
|-----------|-----------|
| Producer | ~1000 events/sec |
| Kafka Cluster | ~5000 events/sec (total) |
| Flink | ~2000 events/sec (per task) |
| Consumers | ~1000 events/sec each |

### Latency

| Path | Latency |
|------|---------|
| Producer → Kafka | ~5-10ms |
| Kafka → Flink | ~100-200ms |
| Flink → Consumers | ~500-1000ms (includes window closure) |
| **End-to-End** | **~1-2 seconds** |

### Resource Usage (Windows 11 Docker Desktop)

| Component | Memory | CPU |
|-----------|--------|-----|
| Zookeeper | 256MB | Low |
| Kafka Broker (×3) | 512MB each | Medium |
| Flink JobManager | 512MB | Low |
| Flink TaskManager (×2) | 512MB each | Medium |
| Spring Boot Service (×4) | 256MB each | Low |
| **Total** | **~5GB** | **Moderate** |

## Scalability

### Horizontal Scaling

**Add more Kafka brokers**:
- Update docker-compose.yml
- Rebalance partitions

**Add Flink TaskManagers**:
- Scale task parallelism
- Increase slots
- Add more taskmanager services

**Add more consumers**:
- Create new consumer groups
- Each processes a partition

### Vertical Scaling

- Increase JVM heap sizes
- Increase task slots in Flink
- Increase batch sizes in Kafka

## Security (Production Recommendations)

- Enable SASL/SSL for Kafka
- Implement authentication for Spring Boot services
- Encrypt data in transit
- Add network policies
- Audit logging
- Rate limiting on REST endpoints

## Monitoring & Observability

### Logs
- Spring Boot: structured JSON logs
- Flink: detailed job logs
- Kafka: broker logs

### Metrics
- Flink UI: http://localhost:8081
- Spring Actuator: /actuator/metrics
- Kafka: JMX metrics

### Alerts
- Flink job failures
- Consumer lag
- Kafka broker failures
- Service unavailability

## Development & Testing

### Unit Testing
- Use JUnit 5
- Mock Kafka with TestContainers
- Mock Flink with LocalStreamEnvironment

### Integration Testing
- Use docker-compose for full stack
- Send test events
- Verify outputs in topics
- Check consumer processing

### Load Testing
- Gradual event generation
- Monitor resource usage
- Check latency degradation
- Test failover scenarios

## Deployment Strategy

### Development
- Local Docker Compose
- Single container per service

### Staging
- Kubernetes cluster
- 3-node Kafka
- Flink on YARN

### Production
- Managed Kafka (AWS MSK, Azure Event Hubs)
- Flink on Kubernetes
- High availability setup
- Monitoring & alerting
- Backup & disaster recovery
