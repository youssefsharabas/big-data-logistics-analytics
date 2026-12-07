#!/bin/bash

# =============================================================================
# HDFS Setup Script
# This script sets up the HDFS directories and uploads the logistics dataset
# =============================================================================

echo "================================================"
echo "  HDFS Setup Script for Logistics Pipeline"
echo "================================================"

# Wait for HDFS to be ready
echo "Waiting for HDFS to be ready..."
sleep 10

# Check if namenode is running
hdfs dfsadmin -report

# Create directories in HDFS
echo ""
echo "Creating HDFS directories..."
hdfs dfs -mkdir -p /data
hdfs dfs -mkdir -p /output/batch_results
hdfs dfs -mkdir -p /spark-warehouse

# Set permissions
echo "Setting HDFS permissions..."
hdfs dfs -chmod -R 777 /data
hdfs dfs -chmod -R 777 /output
hdfs dfs -chmod -R 777 /spark-warehouse

# Upload the dataset to HDFS (assumes data is in /data locally)
echo ""
echo "Uploading logistics dataset to HDFS..."
if [ -f /data/logistics_data.csv ]; then
    hdfs dfs -put -f /data/logistics_data.csv /data/
    echo "Dataset uploaded successfully!"
else
    echo "WARNING: logistics_data.csv not found in /data"
    echo "Please download the dataset and place it in the data directory"
fi

# Verify upload
echo ""
echo "Verifying HDFS contents..."
hdfs dfs -ls /data
hdfs dfs -ls /output

echo ""
echo "================================================"
echo "  HDFS Setup Complete!"
echo "================================================"
