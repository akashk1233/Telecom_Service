#!/bin/bash

# Build script for all services
set -e

echo "========================================="
echo "Building Telecom Pipeline Project"
echo "========================================="

echo ""
echo "1. Building Common Model..."
cd common-model
mvn clean install -q
echo "✓ Common Model built successfully"
cd ..

echo ""
echo "2. Building Telecom Producer..."
cd telecom-producer
mvn clean install -q
echo "✓ Telecom Producer built successfully"
cd ..

echo ""
echo "3. Building Billing Consumer..."
cd billing-consumer
mvn clean install -q
echo "✓ Billing Consumer built successfully"
cd ..

echo ""
echo "4. Building Analytics Consumer..."
cd analytics-consumer
mvn clean install -q
echo "✓ Analytics Consumer built successfully"
cd ..

echo ""
echo "5. Building Fraud Consumer..."
cd fraud-consumer
mvn clean install -q
echo "✓ Fraud Consumer built successfully"
cd ..

echo ""
echo "6. Building Flink Processor..."
cd flink-processor
mvn clean install -q
echo "✓ Flink Processor built successfully"
cd ..

echo ""
echo "========================================="
echo "✓ All services built successfully!"
echo "========================================="
echo ""
echo "Next steps:"
echo "1. Start Docker: docker-compose up -d"
echo "2. Start consumers in separate terminals"
echo "3. Start producer: mvn spring-boot:run"
echo ""
