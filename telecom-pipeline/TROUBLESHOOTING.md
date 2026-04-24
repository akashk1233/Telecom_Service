# Troubleshooting Guide

## Windows-Specific Issues

### Issue 1: Docker Desktop Not Running

**Symptom**: `docker: command not found` or `Cannot connect to Docker daemon`

**Solution**:
1. Open Docker Desktop from Start Menu
2. Wait for "Engine running" notification
3. Verify: `docker ps`

### Issue 2: Port Already in Use

**Symptom**: `Address already in use` when starting services

**Solution**:
```powershell
# Find process using port 8080
netstat -ano | findstr :8080

# Kill the process (replace PID with actual ID)
taskkill /PID <PID> /F

# Alternative: Change port in application.yml
```

### Issue 3: Maven Not Found

**Symptom**: `'mvn' is not recognized as an internal or external command`

**Solution**:
```powershell
# Check Java
java -version

# Check Maven
mvn -version

# If not found, add to PATH or use full path
"C:\Program Files\Maven\bin\mvn" clean install
```

### Issue 4: Insufficient Docker Memory

**Symptom**: Container exits or OOM errors

**Solution**:
1. Open Docker Desktop Settings
2. Go to Resources → Memory
3. Increase to 4GB minimum (6GB recommended)
4. Apply & Restart

### Issue 5: WSL2 Issues

**Symptom**: Docker operations very slow on Windows

**Solution**:
1. Ensure WSL2 is enabled
2. Check: `wsl --list --verbose`
3. If using WSL1, upgrade: `wsl --set-version Ubuntu 2`

---

## Build Issues

### Issue 6: Maven Dependency Download Fails

**Symptom**: `[ERROR] Failed to resolve dependency`

**Solution**:
```bash
# Clear cache
mvn clean dependency:purge-local-repository

# Try with force update
mvn clean install -U

# Check internet connection
ping maven.apache.org
```

### Issue 7: Java Version Mismatch

**Symptom**: `Unsupported class version` or version errors

**Solution**:
```powershell
# Check Java version
java -version
# Should show Java 21

# Set JAVA_HOME if needed
$env:JAVA_HOME="C:\Program Files\Java\jdk-21"
[Environment]::SetEnvironmentVariable("JAVA_HOME", "C:\Program Files\Java\jdk-21", "Machine")
```

### Issue 8: Build Hangs or Timeout

**Symptom**: Build never completes

**Solution**:
```bash
# Cancel (Ctrl+C) and retry with options
mvn clean install -DskipTests -T 1

# Increase timeout
mvn -X clean install -o  # offline mode
```

### Issue 9: JAR Files Won't Build

**Symptom**: `[ERROR] no main manifest attribute in JAR`

**Solution**:
```xml
<!-- Ensure plugin in pom.xml: -->
<plugin>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-maven-plugin</artifactId>
</plugin>
```

---

## Docker Issues

### Issue 10: Container Won't Start

**Symptom**: Container exits immediately or restarts

**Solution**:
```bash
# Check logs
docker logs <container-name>

# Run interactively to see errors
docker run -it <image-name> /bin/bash

# Check resources
docker stats
```

### Issue 11: Network Errors Between Services

**Symptom**: Services can't communicate: `Connection refused`

**Solution**:
```bash
# Check network
docker network ls
docker network inspect telecom-net

# Verify service discovery works
docker exec <container> ping <other-service>

# Example:
docker exec telecom-producer ping kafka-broker-1
```

### Issue 12: Kafka Broker Won't Start

**Symptom**: Kafka container keeps restarting

**Solution**:
```bash
# Check Zookeeper first
docker logs telecom-pipeline-zookeeper-1

# Check Kafka logs
docker logs telecom-pipeline-kafka-broker-1-1

# Common issue: Zookeeper not ready
# Solution: Wait for zookeeper health check before starting brokers
```

### Issue 13: Flink Job Won't Deploy

**Symptom**: JAR file not found or job submission fails

**Solution**:
```bash
# Check if JAR was created
ls flink-processor/target/flink-processor-job.jar

# Rebuild
cd flink-processor
mvn clean package -DskipTests

# Manual submission
docker exec telecom-pipeline-flink-jobmanager-1 \
  flink run -d /path/to/jar.jar
```

### Issue 14: Too Many Open Files

**Symptom**: `Too many open files` error in Kafka

**Solution**:
```bash
# On Mac/Linux (not Windows, but for reference)
# Windows doesn't have ulimit, but check:
# Docker Desktop → Preferences → Resources
# Increase File Descriptors

# Alternative: Reduce number of brokers from 3 to 2
```

---

## Runtime Issues

### Issue 15: Producer Can't Connect to Kafka

**Symptom**: Producer fails to publish events

**Solution**:
```bash
# Check Kafka is running
docker-compose ps

# Test connectivity
curl -X POST http://localhost:8080/api/producer/health

# Check producer logs for connection errors
mvn spring-boot:run -D org.slf4j.impl.StaticLoggerBinder
```

### Issue 16: Consumer Not Receiving Messages

**Symptom**: Topics exist but consumer shows 0 messages

**Solution**:
```bash
# Verify topic has messages
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-run-class kafka.tools.GetOffsetShell \
  --broker-list kafka-broker-1:29092 \
  --topic telecom-events

# Check consumer group lag
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-consumer-groups \
  --bootstrap-server kafka-broker-1:29092 \
  --group billing-consumer-group \
  --describe

# If LAG is high, consumer might be stuck
# Solution: Reset offsets
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-consumer-groups \
  --bootstrap-server kafka-broker-1:29092 \
  --group billing-consumer-group \
  --reset-offsets --to-latest --execute
```

### Issue 17: Flink Job Fails to Process

**Symptom**: Job shows in Flink UI but not processing

**Solution**:
```bash
# Check Flink logs
docker logs telecom-pipeline-flink-jobmanager-1

# Check task manager availability
docker exec telecom-pipeline-flink-jobmanager-1 \
  curl http://localhost:8081/v1/taskmanagers

# Restart job
docker stop telecom-pipeline-flink-jobmanager-1
docker start telecom-pipeline-flink-jobmanager-1

# Resubmit job after restart
cd flink-processor
mvn exec:java -Dexec.mainClass="com.telecom.flink.TelecomEventProcessor"
```

### Issue 18: Out of Memory Errors

**Symptom**: `java.lang.OutOfMemoryError` in services

**Solution**:
```bash
# Option 1: Increase JVM heap
# In application.yml or docker-compose.yml
environment:
  - JVM_OPTS=-Xms512m -Xmx1024m

# Option 2: Increase Docker memory limit
docker update -m 2gb <container>

# Option 3: Reduce batch size/parallelism
```

### Issue 19: Slow Processing / High Latency

**Symptom**: Events take too long to process

**Cause**: Usually resource constrained

**Solution**:
```bash
# Check resource usage
docker stats --no-stream

# If CPU or Memory maxed:
1. Increase Docker resources
2. Reduce parallelism in Flink
3. Reduce batch size
4. Reduce number of concurrent producers

# Profile the bottleneck
# Most likely: Flink window aggregation waiting for watermark
```

### Issue 20: Fraud Alerts Not Triggered

**Symptom**: High-frequency events sent but no alert

**Solution**:
```bash
# Verify threshold in code
# TelecomEventProcessor.java:
// if (pe.getEventCount() > 50 || pe.getAverageUsage() > 200)

# Verify event timestamps
# Events need to be within same 5-minute window

# Check Flink processing time
docker logs telecom-pipeline-flink-jobmanager-1

# Manually check fraud-alerts topic
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic fraud-alerts \
  --from-beginning
```

---

## Debugging Techniques

### Enable Debug Logging

```yaml
# In application.yml
logging:
  level:
    root: INFO
    com.telecom: DEBUG
    org.apache.kafka: DEBUG
    org.springframework.kafka: DEBUG
```

### Check All Services

```bash
# Health of all services
curl http://localhost:8080/api/producer/health
curl http://localhost:8081/api/actuator/health
curl http://localhost:8082/api/actuator/health
curl http://localhost:8083/api/actuator/health

# Flink status
curl http://localhost:8081/v1/overview
```

### Kafka Topic Inspection

```bash
# List all topics
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-topics --list --bootstrap-server kafka-broker-1:29092

# Describe topic
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-topics --describe --topic telecom-events \
  --bootstrap-server kafka-broker-1:29092

# Consumer group status
docker exec telecom-pipeline-kafka-broker-1-1 \
  kafka-consumer-groups \
  --describe --group billing-consumer-group \
  --bootstrap-server kafka-broker-1:29092
```

### Container Logs

```bash
# Recent logs
docker logs -f --tail 50 <container-name>

# Time-filtered
docker logs --since 10m <container-name>

# All services
docker-compose logs -f
```

### Network Debugging

```bash
# Test connectivity from container
docker exec <container> ping <host>
docker exec <container> curl http://<service>:8080

# Port verification
netstat -ano | findstr :9092

# DNS within Docker
docker exec <container> nslookup kafka-broker-1
```

---

## Quick Fixes

| Issue | Quick Fix |
|-------|-----------|
| Container won't start | `docker-compose down -v && docker-compose up -d` |
| Services can't communicate | `docker exec <c> ping <service>` |
| Out of memory | Increase Docker desktop memory limit |
| Port in use | `netstat -ano \| findstr :PORT` then `taskkill /PID <PID> /F` |
| Stale offsets | `kafka-consumer-groups --reset-offsets --to-latest --execute` |
| Flink job stuck | Restart: `docker restart <jobmanager>` |
| Build timeout | `mvn clean install -T 1C` (single threaded) |
| Slow network | Check Docker bridge network isn't saturated |

---

## Support Resources

### Logs Location
- **Spring Boot**: Terminal where `mvn spring-boot:run` executed
- **Docker**: `docker logs <container>`
- **Flink**: http://localhost:8081 (UI) + container logs

### Common Configuration Files
- Docker: `docker-compose.yml`
- Spring Boot: `**/src/main/resources/application.yml`
- Flink: `TelecomEventProcessor.java` (embedded config)
- Kafka: `docker-compose.yml` (environment variables)

### Useful Commands

```bash
# View everything
docker-compose logs -f

# View one service
docker logs -f telecom-producer

# Rebuild from scratch
docker-compose down -v
mvn clean install
docker-compose up -d

# Full reset
docker system prune -a
```

### When All Else Fails

```bash
# Nuclear option: Complete clean slate
docker-compose down -v
docker system prune -a
mvn clean
mvn install
docker-compose up -d

# Wait 60 seconds, then test
curl -X POST http://localhost:8080/api/producer/single
```

---

## Getting Help

1. **Check logs first**: `docker logs <service>`
2. **Search issue**: Google the error message
3. **Test connectivity**: `docker exec <c> ping <service>`
4. **Review code**: Check relevant service's main class
5. **Check thresholds**: Verify Flink fraud detection thresholds
6. **Try clean build**: Remove docker volumes and rebuild

---

## Performance Optimization

If system is running but slow:

1. **Increase Docker resources**:
   - Memory: 6GB
   - CPUs: 4+

2. **Optimize Flink**:
   - Increase parallelism from 2 to 4
   - Increase task slots

3. **Optimize Kafka**:
   - Increase broker heap
   - Increase partition count

4. **Optimize Spring Boot**:
   - Increase JVM heap
   - Reduce batch delays

5. **Profile bottleneck**:
   - Monitor CPU/Memory with `docker stats`
   - Check Flink UI for slow operators
   - Check consumer lag
