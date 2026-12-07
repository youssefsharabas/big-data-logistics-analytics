#!/bin/bash

# =============================================================================
# Spark Job Submission Script
# Submits the Logistics Batch Processor job to Spark cluster
# =============================================================================

echo "================================================"
echo "  Spark Job Submission - Logistics Batch Processor"
echo "================================================"

# Configuration
SPARK_MASTER="spark://spark-master:7077"
JAR_PATH="/opt/spark-apps/target/batch-processing-1.0.0.jar"
MAIN_CLASS="com.logistics.batch.LogisticsBatchProcessor"
INPUT_PATH="hdfs://namenode:9000/data/logistics_data.csv"
OUTPUT_PATH="hdfs://namenode:9000/output/batch_results"

# Check if JAR exists
if [ ! -f "$JAR_PATH" ]; then
    echo "ERROR: JAR file not found at $JAR_PATH"
    echo "Please build the project first using: mvn clean package"
    exit 1
fi

echo "Submitting Spark job..."
echo "Master: $SPARK_MASTER"
echo "JAR: $JAR_PATH"
echo "Input: $INPUT_PATH"
echo "Output: $OUTPUT_PATH"
echo ""

# Submit the Spark job
spark-submit \
    --class $MAIN_CLASS \
    --master $SPARK_MASTER \
    --deploy-mode client \
    --executor-memory 1g \
    --driver-memory 1g \
    --num-executors 2 \
    --executor-cores 1 \
    --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
    $JAR_PATH \
    $INPUT_PATH \
    $OUTPUT_PATH

# Check result
if [ $? -eq 0 ]; then
    echo ""
    echo "================================================"
    echo "  Spark Job Completed Successfully!"
    echo "================================================"
    echo ""
    echo "Results are stored in HDFS at: $OUTPUT_PATH"
    echo "To view results, use: hdfs dfs -ls $OUTPUT_PATH"
else
    echo ""
    echo "================================================"
    echo "  Spark Job Failed!"
    echo "================================================"
    exit 1
fi
