#!/bin/bash

# Test producer script
echo "========================================="
echo "Testing Telecom Event Producer"
echo "========================================="

# Check if producer is running
echo ""
echo "Checking producer health..."
if curl -s http://localhost:8080/api/producer/health > /dev/null; then
    echo "✓ Producer is running"
else
    echo "✗ Producer is not running"
    exit 1
fi

# Send single event
echo ""
echo "Sending single event..."
curl -s -X POST http://localhost:8080/api/producer/single | jq . || echo "OK"

# Send batch
echo ""
echo "Sending batch of 10 events..."
curl -s -X POST "http://localhost:8080/api/producer/batch?count=10" | jq . || echo "OK"

# Send high-frequency pattern
echo ""
echo "Sending high-frequency pattern (fraud test)..."
curl -s -X POST "http://localhost:8080/api/producer/high-frequency?subscriberId=SUB_5555&count=25" | jq . || echo "OK"

echo ""
echo "========================================="
echo "✓ Test events sent!"
echo "========================================="
echo ""
echo "Check logs in consumer terminals to see processing"
