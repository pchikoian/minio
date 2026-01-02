#!/bin/bash

# Helper script to run MinIO lock tests in Docker

set -e

echo "MinIO Lock Test Runner"
echo "======================"
echo ""

# Check if docker-compose is running
if ! docker ps | grep -q minio; then
    echo "Starting MinIO and Java test environment..."
    docker compose up -d
    echo "Waiting for MinIO to be ready..."
    sleep 5
else
    echo "MinIO is already running"
fi

# Run the Java tests
echo ""
echo "Running Java lock reproduction tests..."
echo "========================================"
docker compose exec java-test mvn clean compile exec:java

echo ""
echo "Tests completed!"
