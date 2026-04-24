# Project Structure & File Guide

## Root Directory: `c:\Users\POC_7152\Desktop\POC\telecom-pipeline`

```
telecom-pipeline/
├── docker-compose.yml                 # Docker infrastructure
├── pom.xml                            # Maven aggregator (multi-module)
├── README.md                          # Main documentation
├── QUICKSTART-WINDOWS.md              # Windows quick start guide
├── ARCHITECTURE.md                    # System architecture details
├── TESTING.md                         # Comprehensive testing guide
├── TROUBLESHOOTING.md                 # Troubleshooting & debugging
│
├── build-all.bat                      # Windows build script
├── build-all.sh                       # Unix build script
├── start-infrastructure.bat           # Windows start Docker
├── start-infrastructure.sh            # Unix start Docker
├── test-producer.bat                  # Windows test script
├── test-producer.sh                   # Unix test script
├── stop-infrastructure.bat            # Windows stop Docker
├── stop-infrastructure.sh             # Unix stop Docker
│
├── common-model/                      # Shared domain models
│   ├── pom.xml
│   └── src/main/java/com/telecom/model/
│       ├── TelecomEvent.java         # Producer event model
│       ├── ProcessedEvent.java        # Flink output model
│       └── FraudAlert.java            # Fraud alert model
│
├── telecom-producer/                  # Spring Boot event producer
│   ├── pom.xml
│   ├── src/main/java/com/telecom/producer/
│   │   ├── TelecomProducerApplication.java
│   │   ├── config/
│   │   │   └── KafkaProducerConfig.java
│   │   ├── controller/
│   │   │   └── EventProducerController.java
│   │   └── service/
│   │       └── EventProducerService.java
│   └── src/main/resources/
│       └── application.yml
│
├── flink-processor/                   # Apache Flink stream processor
│   ├── pom.xml
│   └── src/main/java/com/telecom/flink/
│       ├── TelecomEventProcessor.java
│       └── function/
│           ├── TelecomEventDeserializer.java
│           ├── ProcessedEventSerializer.java
│           ├── FraudAlertSerializer.java
│           └── EventAggregateFunction.java
│
├── billing-consumer/                  # Spring Boot billing service
│   ├── pom.xml
│   ├── src/main/java/com/telecom/billing/
│   │   ├── BillingConsumerApplication.java
│   │   └── listener/
│   │       └── BillingListener.java
│   └── src/main/resources/
│       └── application.yml
│
├── analytics-consumer/                # Spring Boot analytics service
│   ├── pom.xml
│   ├── src/main/java/com/telecom/analytics/
│   │   ├── AnalyticsConsumerApplication.java
│   │   └── listener/
│   │       └── AnalyticsListener.java
│   └── src/main/resources/
│       └── application.yml
│
└── fraud-consumer/                    # Spring Boot fraud detection service
    ├── pom.xml
    ├── src/main/java/com/telecom/fraud/
    │   ├── FraudConsumerApplication.java
    │   └── listener/
    │       └── FraudListener.java
    └── src/main/resources/
        └── application.yml
```

## File Descriptions

### Configuration Files

#### `docker-compose.yml`
- Defines entire Docker infrastructure
- 3 Kafka brokers with replication
- Zookeeper for coordination
- Flink JobManager + 2 TaskManagers
- Kafka topic initialization service
- Network configuration for service discovery

#### `pom.xml` (Root)
- Maven aggregator for multi-module build
- Builds all 6 modules in correct order

### Documentation Files

#### `README.md`
- **Purpose**: Main user guide
- **Contents**:
  - Architecture overview
  - Prerequisites
  - Quick start (3-step setup)
  - Testing procedures
  - Event schemas
  - Fault tolerance testing
  - Performance tuning
  - Troubleshooting links

#### `QUICKSTART-WINDOWS.md`
- **Purpose**: Windows-specific quick start
- **Contents**:
  - Step-by-step Windows setup
  - PowerShell commands
  - Port references
  - Common issues for Windows users

#### `ARCHITECTURE.md`
- **Purpose**: Deep technical documentation
- **Contents**:
  - System architecture diagram
  - Component details and responsibilities
  - Data flow (end-to-end)
  - Fault tolerance mechanisms
  - Performance considerations
  - Scalability options
  - Security recommendations
  - Monitoring & observability

#### `TESTING.md`
- **Purpose**: Comprehensive test suite
- **Contents**:
  - 12 complete test scenarios
  - Step-by-step instructions
  - Expected results
  - Pass criteria
  - Performance metrics
  - Troubleshooting failures
  - Test report template

#### `TROUBLESHOOTING.md`
- **Purpose**: Problem resolution guide
- **Contents**:
  - 20+ common issues
  - Symptoms and solutions
  - Windows-specific problems
  - Build issues
  - Docker issues
  - Runtime issues
  - Debugging techniques
  - Quick fixes table

### Build & Execution Scripts

#### Windows Scripts (`.bat` files)
- `build-all.bat`: Compiles all modules
- `start-infrastructure.bat`: Starts Docker services
- `test-producer.bat`: Sends test events
- `stop-infrastructure.bat`: Stops Docker

#### Unix Scripts (`.sh` files)
- `build-all.sh`: Same as Windows bat
- `start-infrastructure.sh`: Same as Windows bat
- `test-producer.sh`: Same as Windows bat
- `stop-infrastructure.sh`: Same as Windows bat
- `monitor-kafka.sh`: Kafka topic consumer

### Module: common-model

**Purpose**: Shared domain models used across all services

**Files**:
- `TelecomEvent.java`: Event model for raw events (producer → Kafka)
- `ProcessedEvent.java`: Aggregated event model (Flink → consumers)
- `FraudAlert.java`: Fraud alert model (Flink → fraud consumer)

**Key Features**:
- JSON serialization via Jackson
- Lombok for boilerplate reduction
- Event ID generation
- All necessary fields for pipeline

### Module: telecom-producer

**Purpose**: Generate and publish telecom events

**Key Files**:
- `TelecomProducerApplication.java`: Spring Boot entry point
- `EventProducerService.java`: Business logic for event generation
- `EventProducerController.java`: REST API endpoints
- `KafkaProducerConfig.java`: Kafka template configuration
- `application.yml`: Service configuration

**Capabilities**:
- Single event generation
- Batch event generation
- High-frequency pattern generation (fraud testing)
- REST endpoints on port 8080

### Module: flink-processor

**Purpose**: Stream processing with windowing and anomaly detection

**Key Files**:
- `TelecomEventProcessor.java`: Main Flink job
- `TelecomEventDeserializer.java`: Custom deserializer
- `EventAggregateFunction.java`: Window aggregation logic
- `ProcessedEventSerializer.java`: Output serialization
- `FraudAlertSerializer.java`: Alert serialization

**Processing**:
- 5-minute tumbling windows
- Per-subscriber aggregation
- Fraud detection: high frequency or unusual usage
- Output to processed-events and fraud-alerts topics

### Module: billing-consumer

**Purpose**: Process events for billing calculations

**Key Files**:
- `BillingConsumerApplication.java`: Spring Boot entry point
- `BillingListener.java`: Kafka listener for processed-events
- `application.yml`: Service configuration

**Features**:
- Listens to processed-events topic
- Calculates billing (10 cents per usage unit)
- Maintains subscriber billing totals
- Runs on port 8081

### Module: analytics-consumer

**Purpose**: Aggregate metrics and analytics

**Key Files**:
- `AnalyticsConsumerApplication.java`: Spring Boot entry point
- `AnalyticsListener.java`: Kafka listener for processed-events
- `application.yml`: Service configuration

**Features**:
- Listens to processed-events topic
- Tracks total events and unique subscribers
- Calculates average usage
- Per-subscriber metrics
- Runs on port 8082

### Module: fraud-consumer

**Purpose**: Detect and alert on fraudulent patterns

**Key Files**:
- `FraudConsumerApplication.java`: Spring Boot entry point
- `FraudListener.java`: Kafka listener for fraud-alerts
- `application.yml`: Service configuration

**Features**:
- Listens to fraud-alerts topic
- Logs fraud alerts prominently
- Tracks high-risk subscribers
- Provides alert history
- Runs on port 8083

## File Statistics

| Category | Count |
|----------|-------|
| Java Source Files | 19 |
| Configuration Files | 7 |
| POM Files | 7 |
| Documentation Files | 5 |
| Scripts | 8 |
| Docker Files | 1 |
| **Total** | **47** |

## Key Metrics

### Code Size
- Total Lines of Code: ~3,000
- Flink Job: ~400 LOC
- Spring Boot Services: ~1,500 LOC
- Common Models: ~200 LOC

### Kafka Topics
- Partitions: 3 per topic
- Replication Factor: 2
- Total Topics: 3

### Processing
- Flink Window: 5 minutes
- Flink Parallelism: 2 (configurable)
- Fraud Threshold: 50 events or avg usage > 200

### Ports
- Producer: 8080
- Billing: 8081
- Analytics: 8082
- Fraud: 8083
- Flink UI: 8081
- Kafka Brokers: 9092, 9094, 9096
- Zookeeper: 2181

## Build Dependency Order

```
1. common-model (dependency for all)
   ↓
2. telecom-producer
3. billing-consumer
4. analytics-consumer
5. fraud-consumer
6. flink-processor (can run in parallel with 2-5)
```

## Runtime Startup Order

```
1. docker-compose up -d (Kafka, Zookeeper, Flink)
   ↓ Wait for health checks
2. Start consumers (billing, analytics, fraud)
   ↓
3. Start Flink processor
   ↓
4. Start producer
```

## Technology Stack Summary

| Component | Technology | Version |
|-----------|-----------|---------|
| Messaging | Apache Kafka | 7.5.0 |
| Coordination | Zookeeper | 7.5.0 |
| Streaming | Apache Flink | 1.17.1 |
| App Framework | Spring Boot | 3.2.0 |
| JDK | Java | 21 |
| Build | Maven | 3.8+ |
| Serialization | Jackson | 2.16.0 |
| Logging | SLF4J | 2.0.9 |
| Infrastructure | Docker | 4.x+ |

---

## Quick Reference

### To Start Everything
```bash
build-all.bat
start-infrastructure.bat
# Then start 5 services in separate terminals
```

### To Send Events
```bash
test-producer.bat
# Or manually:
curl -X POST http://localhost:8080/api/producer/batch?count=10
```

### To Monitor
```bash
docker-compose ps
curl http://localhost:8081  # Flink UI
docker logs -f <service>
```

### To Cleanup
```bash
stop-infrastructure.bat
docker system prune -a
```
