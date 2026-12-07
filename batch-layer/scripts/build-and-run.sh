#!/bin/bash

# =============================================================================
# Build and Run Script
# Builds the Java project and submits the Spark job
# =============================================================================

echo "================================================"
echo "  Build and Run - Logistics Batch Processor"
echo "================================================"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")/spark-apps"

# Step 1: Build the project
echo ""
echo "[Step 1] Building Maven project..."
cd "$PROJECT_DIR"

if command -v mvn &> /dev/null; then
    mvn clean package -DskipTests
else
    echo "Maven not found. Attempting to use Docker..."
    docker run --rm -v "$PROJECT_DIR":/app -w /app maven:3.8-openjdk-8 mvn clean package -DskipTests
fi

if [ $? -ne 0 ]; then
    echo "Build failed!"
    exit 1
fi

echo "Build successful!"

# Step 2: Submit the Spark job
echo ""
echo "[Step 2] Submitting Spark job..."
cd "$SCRIPT_DIR"
./submit-spark-job.sh

echo ""
echo "================================================"
echo "  Build and Run Complete!"
echo "================================================"
