# Part A: Batch Processing Layer

This is the implementation of the **Batch Processing Layer** for the Real-Time & Batch Logistics Performance Analysis project.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│                    BATCH PROCESSING LAYER                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────────┐   │
│  │   HDFS       │───▶│ Apache Spark │───▶│ Results (HDFS)   │   │
│  │ (Storage)    │    │ (Processing) │    │ (Parquet)        │   │
│  └──────────────┘    └──────────────┘    └──────────────────┘   │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │                    Docker Containers                      │   │
│  │  • namenode       - HDFS NameNode                        │   │
│  │  • datanode       - HDFS DataNode                        │   │
│  │  • spark-master   - Spark Master (Standalone Mode)       │   │
│  │  • spark-worker   - Spark Worker                         │   │
│  └──────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

## Technologies Used

| Component | Technology | Version |
|-----------|------------|---------|
| Language | Java | 8 |
| Storage | Hadoop HDFS | 3.2.1 |
| Processing | Apache Spark | 3.1.1 |
| Resource Manager | Spark Standalone | - |
| Build Tool | Maven | 3.8+ |
| Containerization | Docker | - |

## Project Structure

```
batch-layer/
├── docker-compose.yml           # Docker services configuration
├── README.md                    # This file
├── data/                        # Local data directory (dataset goes here)
│   └── logistics_data.csv       # Downloaded dataset
├── scripts/
│   ├── download-dataset.py      # Python script to download from Kaggle
│   ├── setup-hdfs.sh           # HDFS setup and data upload
│   ├── submit-spark-job.sh     # Spark job submission
│   ├── build-and-run.sh        # Build and execute pipeline
│   └── view-results.sh         # View processing results
└── spark-apps/
    ├── pom.xml                 # Maven build configuration
    └── src/main/java/com/logistics/batch/
        └── LogisticsBatchProcessor.java   # Main Spark application
```

## Quick Start Guide

### Prerequisites

1. **Docker** and **Docker Compose** installed
2. **Python 3.x** with pip (for dataset download)
3. **Kaggle Account** with API credentials configured

### Step 1: Download the Dataset

```bash
# Install kagglehub if not installed
pip install kagglehub

# Run the download script
python scripts/download-dataset.py
```

Or manually download from [Kaggle](https://www.kaggle.com/datasets/ziya07/smart-logistics-supply-chain-dataset) and place the CSV in the `data/` directory as `logistics_data.csv`.

### Step 2: Start Docker Services

```bash
# Navigate to batch-layer directory
cd batch-layer

# Start all services
docker-compose up -d

# Verify services are running
docker-compose ps
```

### Step 3: Setup HDFS and Upload Data

```bash
# Execute HDFS setup inside namenode container
docker exec -it namenode bash /data/scripts/setup-hdfs.sh
```

Or manually:
```bash
# Access namenode container
docker exec -it namenode bash

# Create directories
hdfs dfs -mkdir -p /data
hdfs dfs -mkdir -p /output/batch_results

# Upload dataset
hdfs dfs -put /data/logistics_data.csv /data/
```

### Step 4: Build the Spark Application

```bash
# Build using Maven (requires Maven installed locally)
cd spark-apps
mvn clean package

# OR build using Docker
docker run --rm -v $(pwd)/spark-apps:/app -w /app maven:3.8-openjdk-8 mvn clean package
```

### Step 5: Submit the Spark Job

```bash
# Copy JAR to spark-master container
docker cp spark-apps/target/batch-processing-1.0.0.jar spark-master:/opt/spark-apps/

# Submit the job
docker exec -it spark-master spark-submit \
    --class com.logistics.batch.LogisticsBatchProcessor \
    --master spark://spark-master:7077 \
    /opt/spark-apps/batch-processing-1.0.0.jar
```

### Step 6: View Results

```bash
# Access namenode and view results
docker exec -it namenode bash

# List results
hdfs dfs -ls /output/batch_results/

# View results using Spark shell
docker exec -it spark-master spark-shell
# scala> spark.read.parquet("hdfs://namenode:9000/output/batch_results/asset_utilization_scores").show()
```

## Implemented Tasks

### Task 1: Data Setup & Ingestion ✅
- Loads CSV data from HDFS into Spark DataFrame
- Configured SparkSession for Standalone mode
- Schema inference and data validation

### Task 2: Asset Utilization Score ✅
- Calculates average `Asset_Utilization` per `Asset_ID`
- Calculates total `Logistics_Delay` per `Asset_ID`
- Uses Spark DataFrame API with `groupBy` and `agg`

### Task 3: Top Delay Reasons ✅
- Identifies top 5 most frequent `Logistics_Delay_Reason` values
- Includes average delay duration per reason
- Simple count, sort, and limit aggregation

### Task 4: Route Performance Ranking ✅
- Groups data by geographic regions (rounded Lat/Long)
- Calculates average `Waiting_Time` per region
- Uses Spark Window Functions (`row_number`, `percent_rank`)
- Returns top 10 regions with highest waiting times

### Task 5: Batch Result Storage ✅
- Stores all results to HDFS as Parquet files
- Three output directories:
  - `/output/batch_results/asset_utilization_scores`
  - `/output/batch_results/top_delay_reasons`
  - `/output/batch_results/route_performance_ranking`

## Web UIs

| Service | URL | Description |
|---------|-----|-------------|
| HDFS NameNode | http://localhost:9870 | HDFS file browser and cluster info |
| Spark Master | http://localhost:8080 | Spark cluster management |
| Spark Worker | http://localhost:8081 | Worker status and tasks |

## Troubleshooting

### HDFS Not Ready
```bash
# Check namenode logs
docker logs namenode

# Wait for safemode to end
docker exec -it namenode hdfs dfsadmin -safemode wait
```

### Spark Job Fails
```bash
# Check Spark logs
docker logs spark-master
docker logs spark-worker

# Verify HDFS connectivity
docker exec -it spark-master hdfs dfs -ls /
```

### Memory Issues
Increase memory in `docker-compose.yml`:
```yaml
environment:
  - SPARK_WORKER_MEMORY=4g
```

## Stopping Services

```bash
# Stop all containers
docker-compose down

# Stop and remove volumes
docker-compose down -v
```
