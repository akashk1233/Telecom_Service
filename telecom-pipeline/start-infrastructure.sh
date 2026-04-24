#!/bin/bash

# Start infrastructure
echo "========================================="
echo "Starting Telecom Pipeline Infrastructure"
echo "========================================="

docker-compose up -d

echo ""
echo "Waiting for services to be healthy..."
sleep 10

echo ""
echo "Checking service status..."
docker-compose ps

echo ""
echo "========================================="
echo "✓ Infrastructure started successfully!"
echo "========================================="
echo ""
echo "Kafka Brokers:"
echo "  - kafka-broker-1: localhost:9092"
echo "  - kafka-broker-2: localhost:9094"
echo "  - kafka-broker-3: localhost:9096"
echo ""
echo "Flink JobManager: http://localhost:8081"
echo ""
echo "Topics created:"
docker exec telecom-pipeline-kafka-broker-1-1 kafka-topics --list --bootstrap-server kafka-broker-1:29092
