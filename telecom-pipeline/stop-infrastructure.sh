#!/bin/bash

# Stop infrastructure and cleanup
echo "========================================="
echo "Stopping Telecom Pipeline Infrastructure"
echo "========================================="

docker-compose down

echo ""
echo "========================================="
echo "✓ Infrastructure stopped"
echo "========================================="
echo ""
echo "To remove volumes (clean slate):"
echo "  docker-compose down -v"
