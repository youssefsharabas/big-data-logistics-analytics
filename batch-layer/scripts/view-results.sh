#!/bin/bash

# =============================================================================
# View Results Script
# Displays the batch processing results from HDFS
# =============================================================================

echo "================================================"
echo "  Batch Processing Results Viewer"
echo "================================================"

OUTPUT_PATH="/output/batch_results"

echo ""
echo "Listing all result directories..."
hdfs dfs -ls $OUTPUT_PATH

echo ""
echo "=========================================="
echo "  Asset Utilization Scores"
echo "=========================================="
hdfs dfs -ls $OUTPUT_PATH/asset_utilization_scores

echo ""
echo "=========================================="
echo "  Top Delay Reasons"
echo "=========================================="
hdfs dfs -ls $OUTPUT_PATH/top_delay_reasons

echo ""
echo "=========================================="
echo "  Route Performance Ranking"
echo "=========================================="
hdfs dfs -ls $OUTPUT_PATH/route_performance_ranking

echo ""
echo "================================================"
echo "  To read Parquet files, use Spark shell:"
echo "  spark-shell --master spark://spark-master:7077"
echo "  scala> spark.read.parquet(\"hdfs://namenode:9000$OUTPUT_PATH/asset_utilization_scores\").show()"
echo "================================================"
