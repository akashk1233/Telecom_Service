# Testing & Validation Guide

## Pre-Testing Checklist

- [ ] Docker Desktop is running
- [ ] All services are built with `mvn clean install`
- [ ] Docker containers are healthy: `docker-compose ps`
- [ ] Kafka topics are created
- [ ] Flink JobManager is accessible at http://localhost:8081

## Test 1: Single Event End-to-End

### Objective
Verify that a single event flows through the entire pipeline.

### Steps

1. **Send single event**:
```bash
curl -X POST http://localhost:8080/api/producer/single
```

2. **Check telecom-events topic**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic telecom-events \
  --max-messages 1 \
  --from-beginning
```

3. **Verify producer logs**:
- Look for: `Event sent for subscriber SUB_XXXX to partition 0 with offset 0`

4. **Wait 10-15 seconds** (for Flink window processing)

5. **Check processed-events topic**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-stream kafka-broker-1:29092 \
  --topic processed-events \
  --from-beginning \
  --max-messages 1
```

6. **Expected result**:
- ProcessedEvent appears in 5-60 seconds (depending on event time window)

### Pass Criteria
- [x] Event appears in telecom-events
- [x] Event processed and appears in processed-events
- [x] Consumer logs show processing

---

## Test 2: Batch Event Processing

### Objective
Verify batch event generation and parallel processing.

### Steps

1. **Send 10 batch events**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=10"
```

2. **Monitor producer logs**:
- Look for 10 "Event sent" messages
- Verify different subscriber IDs and event types

3. **Check metrics**:
```bash
curl http://localhost:8080/api/actuator/metrics | jq .
```

4. **Wait for window closure** (5 minutes or 300 seconds)

5. **Verify all processed**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-consumer-groups \
  --bootstrap-server kafka-broker-1:29092 \
  --group billing-consumer-group \
  --describe
```

Expected: LAG should be 0

### Pass Criteria
- [x] 10 events produced
- [x] No producer errors
- [x] Consumer group lag = 0

---

## Test 3: Fraud Detection

### Objective
Verify fraud alert generation for high-frequency patterns.

### Steps

1. **Send high-frequency events** (simulates fraud):
```bash
curl -X POST "http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_9999&count=60"
```

2. **Monitor fraud consumer** (real-time):
   - Look for `FRAUD ALERT DETECTED` warnings
   - Check alert type: `HIGH_FREQUENCY`
   - Check risk score: should be > 0.7

3. **Verify in fraud-alerts topic**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic fraud-alerts \
  --from-beginning
```

4. **Check fraud consumer logs**:
- Look for: `[ERROR] ⛔ HIGH RISK ALERT`

### Pass Criteria
- [x] Alert generated within 1 minute
- [x] Risk score > 0.8
- [x] Alert type is HIGH_FREQUENCY
- [x] Correct subscriber ID

---

## Test 4: Consumer Group Offset Management

### Objective
Verify consumer groups track offsets correctly.

### Steps

1. **Send 20 events**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=20"
```

2. **Check all consumer groups**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-consumer-groups \
  --bootstrap-server kafka-broker-1:29092 \
  --list
```

Expected output:
```
flink-processor-group
billing-consumer-group
analytics-consumer-group
fraud-consumer-group
```

3. **Check each group's lag**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-consumer-groups \
  --bootstrap-server kafka-broker-1:29092 \
  --group billing-consumer-group \
  --describe
```

4. **Wait 2 minutes**, then check lag again:
- LAG should decrease to 0

### Pass Criteria
- [x] All consumer groups present
- [x] Offsets advancing
- [x] LAG eventually reaches 0

---

## Test 5: Kafka Replication & Failover

### Objective
Verify data replication and fault tolerance.

### Steps

1. **Send 30 events** (establish baseline):
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=30"
```

2. **Check partition leadership**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-topics \
  --describe \
  --topic telecom-events \
  --bootstrap-server kafka-broker-1:29092
```

Example output:
```
Topic: telecom-events
  Partition: 0  Leader: 1  Replicas: [1,2]  Isr: [1,2]
  Partition: 1  Leader: 2  Replicas: [2,3]  Isr: [2,3]
  Partition: 2  Leader: 3  Replicas: [3,1]  Isr: [3,1]
```

3. **Stop broker 2**:
```bash
docker-compose stop kafka-broker-2
```

4. **Send more events**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=20"
```

5. **Verify system still working**:
- Expect: Producer succeeds with reduced throughput
- Check logs: No fatal errors

6. **Restart broker 2**:
```bash
docker-compose start kafka-broker-2
```

7. **Wait 30 seconds** for broker to rejoin

8. **Verify leadership rebalancing**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-topics \
  --describe \
  --topic telecom-events \
  --bootstrap-server kafka-broker-1:29092
```

### Pass Criteria
- [x] System continues during broker failure
- [x] No data loss
- [x] Producer retries succeed
- [x] Leadership rebalances after recovery

---

## Test 6: Flink Window Aggregation

### Objective
Verify Flink correctly aggregates events in 5-minute windows.

### Steps

1. **Send events across multiple subscribers**:
```bash
# Subscriber 1
curl -X POST "http://localhost:8080/api/producer/batch?count=5"
# Wait 2 seconds
curl -X POST "http://localhost:8080/api/producer/batch?count=5"
# Wait 2 seconds
curl -X POST "http://localhost:8080/api/producer/batch?count=5"
```

2. **Wait for 5-minute window** (or wait for window closure in logs)

3. **Inspect processed-events**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-console-consumer \
  --bootstrap-server kafka-broker-1:29092 \
  --topic processed-events \
  --property print.key=true \
  --property key.separator=" => " \
  --from-beginning \
  --max-messages 3 | jq .
```

Expected:
```json
{
  "subscriberId": "SUB_1234",
  "totalUsage": 1500,
  "eventCount": 15,
  "windowStart": 1712345600000,
  "windowEnd": 1712345900000,
  "averageUsage": 100,
  "processedAt": 1712345901000
}
```

4. **Verify aggregation math**:
- totalUsage = sum of all event usage
- eventCount = count of events
- averageUsage = totalUsage / eventCount

### Pass Criteria
- [x] Window correctly aggregates
- [x] Math is correct
- [x] Window timestamps are accurate

---

## Test 7: Billing Service

### Objective
Verify billing calculations.

### Steps

1. **Send controlled events**:
```bash
curl -X POST "http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_BILL_TEST&count=10"
```

2. **Wait for window** (5 minutes)

3. **Check billing consumer logs**:
- Look for: `Billing calculated for subscriber SUB_BILL_TEST`
- Example: `Billing calculated: 150000 cents (10 units × 10 cents/unit × 150 usage)`

4. **Calculate expected**:
- Each event has usage X
- Billing = X × 10 cents
- Total = sum of all event usage × 10

### Pass Criteria
- [x] Billing logs appear
- [x] Calculations are correct
- [x] Multiple subscribers tracked separately

---

## Test 8: Analytics Service

### Objective
Verify analytics aggregation and reporting.

### Steps

1. **Send diverse events**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=20"
```

2. **Wait for processing** (5 minutes)

3. **Check analytics consumer logs**:
- Look for: `Analytics: Processed X events from Y subscribers`

4. **Monitor metrics**:
```bash
curl http://localhost:8082/api/actuator/metrics | jq .
```

### Pass Criteria
- [x] Analytics logs show event processing
- [x] Metrics are collected
- [x] Multiple subscribers tracked

---

## Test 9: Multiple Concurrent Producers

### Objective
Verify system handles concurrent production.

### Steps

1. **Terminal 1 - Producer instance 1**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=50" &
```

2. **Terminal 2 - Producer instance 2**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=50" &
```

3. **Wait for completion**

4. **Verify in Kafka**:
```bash
docker exec -it telecom-pipeline-kafka-broker-1-1 kafka-run-class \
  kafka.tools.GetOffsetShell \
  --broker-list kafka-broker-1:29092 \
  --topic telecom-events
```

Expected: Total offset = 100+

### Pass Criteria
- [x] All events produced successfully
- [x] No message loss
- [x] Partition distribution balanced

---

## Test 10: System Resource Monitoring

### Objective
Verify system stays within resource limits.

### Steps

1. **Baseline resource usage**:
```bash
docker stats --no-stream
```

Record:
- Memory usage per container
- CPU usage per container

2. **Send continuous load** (30 seconds):
```bash
for i in {1..30}; do
  curl -X POST "http://localhost:8080/api/producer/batch?count=10" &
  sleep 1
done
```

3. **Monitor resources during load**:
```bash
docker stats --no-stream
```

4. **Compare memory/CPU**:
- Should not exceed 2GB per service
- CPU should not be maxed out
- Services should not OOM

### Pass Criteria
- [x] Memory stable
- [x] No OOM kills
- [x] CPU reasonable
- [x] All services remain healthy

---

## Test 11: Error Handling

### Objective
Verify graceful error handling.

### Steps

1. **Kill Flink JobManager**:
```bash
docker kill telecom-pipeline-flink-jobmanager-1
```

2. **Try to send events**:
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=5"
```

3. **Verify producer still works** (Kafka is up)

4. **Restart Flink**:
```bash
docker-compose start flink-jobmanager
```

5. **Wait for job to restart** (~30 seconds)

6. **Verify processing resumes**

### Pass Criteria
- [x] Producer continues
- [x] Events queue in Kafka
- [x] Flink recovers
- [x] Processing resumes

---

## Test 12: End-to-End Scenario

### Objective
Complete realistic scenario.

### Steps

1. **Start monitoring all topics**:
   Open 3 terminals with consumers on each topic

2. **Send initial batch** (30 events):
```bash
curl -X POST "http://localhost:8080/api/producer/batch?count=30"
```

3. **Send high-frequency event** (for fraud):
```bash
curl -X POST "http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_FRAUD_1&count=60"
```

4. **Wait 5+ minutes** and verify:
   - telecom-events: All 90 events
   - processed-events: Aggregated windows
   - fraud-alerts: 1+ alert for SUB_FRAUD_1

5. **Check consumer logs**:
   - Billing: Calculated charges
   - Analytics: Updated metrics
   - Fraud: Alert detected and logged

### Pass Criteria
- [x] All events flow correctly
- [x] Fraud detected
- [x] All consumers process
- [x] No errors in logs

---

## Performance Metrics

### Expected Throughput
- Producer: ~1000 events/sec
- Flink: ~2000 events/sec
- Consumers: ~500 events/sec each

### Expected Latency
- Producer to Kafka: < 20ms
- Kafka to Flink: 100-200ms
- Flink to output: 500ms - 5 minutes (window dependent)

### Expected Resource Usage
- Kafka cluster: ~1.5GB total
- Flink: ~1GB total
- Spring Boot services: ~1GB total
- **Total**: ~4-5GB

---

## Troubleshooting Test Failures

### Test 1-3 Failures

| Symptom | Cause | Solution |
|---------|-------|----------|
| No events in kafka-events | Producer failed | Check producer logs |
| Events in kafka but no processed | Flink not running | Start flink-processor |
| No alerts | Threshold too high | Lower threshold in code |

### Test 4-5 Failures

| Symptom | Cause | Solution |
|---------|-------|----------|
| Consumer group missing | Consumer not started | Start consumer service |
| LAG stuck | Consumer crashed | Restart consumer |
| Broker restart fails | Disk space issue | `docker system prune` |

### Test 6-9 Failures

| Symptom | Cause | Solution |
|---------|-------|----------|
| Window not processing | Event time wrong | Check event timestamps |
| Math wrong | Aggregation bug | Review FraudAggregator code |
| Concurrent error | Partition conflict | Increase partitions to 6 |

### Test 10-12 Failures

| Symptom | Cause | Solution |
|---------|-------|----------|
| Memory leak | Long-lived reference | Restart service |
| CPU maxed | Too much data | Reduce throughput |
| Services down | Resource exhausted | Increase Docker memory |

---

## Test Report Template

```markdown
## Test Execution Report

**Date**: [DATE]
**Tester**: [NAME]
**Environment**: Windows 11 Docker Desktop
**Duration**: [TIME]

### Summary
- Total Tests: 12
- Passed: X
- Failed: Y
- Skipped: Z

### Results

| # | Test | Status | Notes |
|---|------|--------|-------|
| 1 | Single Event | PASS/FAIL | [notes] |
| 2 | Batch | PASS/FAIL | [notes] |
| ... | ... | ... | ... |

### Issues Found
[If any]

### Performance
- Throughput: X events/sec
- Latency: Y ms end-to-end
- Resource: Z% CPU, W GB Memory

### Sign-Off
✓ System ready for deployment
```
