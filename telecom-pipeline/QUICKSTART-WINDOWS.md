# Quick Start Guide for Windows

## Prerequisites

- Docker Desktop running on Windows 11
- JDK 21 installed and in PATH
- Maven 3.8+ installed and in PATH
- Git (optional)

## Step-by-Step Setup

### 1. Navigate to Project

```powershell
cd c:\Users\POC_7152\Desktop\POC\telecom-pipeline
```

### 2. Build All Services

```powershell
.\build-all.bat
```

This builds:
- common-model
- telecom-producer
- billing-consumer
- analytics-consumer
- fraud-consumer
- flink-processor

### 3. Start Docker Infrastructure

```powershell
.\start-infrastructure.bat
```

Wait for all services to be healthy (check with `docker-compose ps`)

### 4. Start Services in Separate Terminal Windows

**Window 1 - Billing Consumer:**
```powershell
cd billing-consumer
mvn spring-boot:run
```

**Window 2 - Analytics Consumer:**
```powershell
cd analytics-consumer
mvn spring-boot:run
```

**Window 3 - Fraud Consumer:**
```powershell
cd fraud-consumer
mvn spring-boot:run
```

**Window 4 - Flink Processor:**
```powershell
cd flink-processor
mvn exec:java -Dexec.mainClass="com.telecom.flink.TelecomEventProcessor"
```

**Window 5 - Telecom Producer:**
```powershell
cd telecom-producer
mvn spring-boot:run
```

### 5. Test the Pipeline

```powershell
.\test-producer.bat
```

This sends:
- 1 single event
- 10 batch events
- 25 high-frequency events (fraud test)

## Monitoring

### View Docker Services

```powershell
docker-compose ps
```

### Check Flink Dashboard

Open browser: http://localhost:8081

### Monitor Kafka Topics

```powershell
# Terminal 6 - Monitor telecom-events
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer `
  --bootstrap-server kafka-broker-1:29092 `
  --topic telecom-events `
  --from-beginning

# Terminal 7 - Monitor processed-events
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer `
  --bootstrap-server kafka-broker-1:29092 `
  --topic processed-events `
  --from-beginning

# Terminal 8 - Monitor fraud-alerts
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer `
  --bootstrap-server kafka-broker-1:29092 `
  --topic fraud-alerts `
  --from-beginning
```

## Cleanup

```powershell
.\stop-infrastructure.bat
```

## Troubleshooting

### Services won't start
1. Check Docker is running: `docker ps`
2. Check Java: `java -version`
3. Check Maven: `mvn -version`

### Kafka topics not created
```powershell
docker logs telecom-pipeline-kafka-init-1
```

### Flink job not running
```powershell
docker logs telecom-pipeline-flink-jobmanager-1
```

### View all logs
```powershell
docker-compose logs -f
```

## Port References

- Producer: http://localhost:8080
- Billing: http://localhost:8081
- Analytics: http://localhost:8082
- Fraud: http://localhost:8083
- Flink JobManager: http://localhost:8081
- Kafka Brokers: 9092, 9094, 9096
- Zookeeper: 2181
