# Deployment Guide: Lambda Architecture for Logistics Analytics

> **Step-by-step instructions for deploying all components**

---

## Prerequisites

Before starting, ensure you have the following installed:

| Requirement | Version | Purpose |
|-------------|---------|---------|
| Docker | Latest | Container runtime |
| Docker Compose | v2+ | Multi-container orchestration |
| Python | 3.x | Kafka producer & dataset download |
| Maven | 3.8+ | Build Java applications (optional - can use Docker) |
| Kaggle Account | — | Dataset download (API credentials configured) |

---

## Project Structure

```
project/
├── README.md                    # This deployment guide
├── batch-layer/                 # Part A: Batch Processing
│   ├── docker-compose.yml       # HDFS + Spark containers
│   ├── data/                    # Dataset directory
│   ├── scripts/                 # Setup & execution scripts
│   └── spark-apps/              # Spark application (Java)
└── stream-layer/                # Part B: Stream Processing
    ├── docker-compose.yml       # Kafka + Flink containers
    ├── data/                    # Dataset directory
    ├── scripts/                 # Kafka producer (Python)
    └── flink-jobs/              # Flink application (Java)
```

---

## Part A: Batch Layer Deployment

### Step 1: Download the Dataset

```powershell
# Navigate to batch-layer
cd batch-layer

# Install kagglehub
pip install kagglehub

# Download dataset
python scripts/download-dataset.py
```

**Alternative:** Download manually from [Kaggle](https://www.kaggle.com/datasets/ziya07/smart-logistics-supply-chain-dataset) and save as `batch-layer/data/logistics_data.csv`

### Step 2: Start Batch Layer Containers

```powershell
cd batch-layer

# Start HDFS and Spark containers
docker-compose up -d

# Verify all 4 containers are running
docker-compose ps
```

**Expected containers:**
- `namenode` - HDFS NameNode
- `datanode` - HDFS DataNode  
- `spark-master` - Spark Master
- `spark-worker` - Spark Worker

### Step 3: Setup HDFS and Upload Data

```powershell
# Wait for HDFS to exit safe mode (important!)
docker exec -it namenode hdfs dfsadmin -safemode wait

# Create directories and upload data
docker exec -it namenode bash -c "
    hdfs dfs -mkdir -p /data
    hdfs dfs -mkdir -p /output/batch_results
    hdfs dfs -put /data/logistics_data.csv /data/
    hdfs dfs -ls /data/
"
```

### Step 4: Build the Spark Application

**Option A: Using local Maven**
```powershell
cd spark-apps
mvn clean package -DskipTests
```

**Option B: Using Docker Maven**
```powershell
docker run --rm -v ${PWD}/spark-apps:/app -w /app maven:3.8-openjdk-8 mvn clean package -DskipTests
```

### Step 5: Submit the Spark Job

```powershell
# Copy JAR to spark-master
docker cp spark-apps/target/batch-processing-1.0.0.jar spark-master:/opt/spark-apps/

# Submit the job
docker exec -it spark-master spark-submit `
    --class com.logistics.batch.LogisticsBatchProcessor `
    --master spark://spark-master:7077 `
    /opt/spark-apps/batch-processing-1.0.0.jar
```

### Step 6: Verify Batch Results

```powershell
# List output files
docker exec -it namenode hdfs dfs -ls /output/batch_results/

# View sample results
docker exec -it spark-master spark-shell --master local[*] -e "
    spark.read.parquet(\"hdfs://namenode:9000/output/batch_results/asset_utilization_scores\").show()
"
```

### Step 7: Export Results to Local CSV

```powershell
# Run export script
python scripts/export_batch_results.py
```

Results will be saved to `batch-layer/results/`

---

## Part B: Stream Layer Deployment

### Step 1: Copy Dataset to Stream Layer

```powershell
# Navigate to stream-layer
cd ../stream-layer

# Copy dataset from batch-layer
Copy-Item ../batch-layer/data/logistics_data.csv ./data/
```

### Step 2: Start Stream Layer Containers

```powershell
cd stream-layer

# Start Kafka and Flink containers
docker-compose up -d

# Wait for services to initialize (~30 seconds)
Start-Sleep -Seconds 30

# Verify all 5 containers are running
docker-compose ps
```

**Expected containers:**
- `zookeeper` - Kafka coordination
- `kafka` - Message broker
- `kafka-ui` - Web interface for Kafka
- `jobmanager` - Flink JobManager
- `taskmanager` - Flink TaskManager

### Step 3: Verify Kafka Topics

```powershell
# Check topics were auto-created
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

**Expected topics:**
- `logistics-events`
- `waiting-time-alerts`
- `traffic-alerts`

### Step 4: Build the Flink Application

**Option A: Using local Maven**
```powershell
cd flink-jobs
mvn clean package -DskipTests
```

**Option B: Using Docker Maven**
```powershell
docker run --rm -v ${PWD}/flink-jobs:/app -w /app maven:3.8-openjdk-8 mvn clean package -DskipTests
```

### Step 5: Submit the Flink Job

```powershell
# Submit job to Flink cluster
docker exec jobmanager flink run `
    -c com.logistics.stream.LogisticsStreamProcessor `
    /opt/flink/usrlib/stream-processing-1.0.0.jar `
    --kafka.bootstrap.servers kafka:29092 `
    --kafka.topic logistics-events `
    --window.size 5
```

### Step 6: Start the Kafka Producer

```powershell
cd scripts

# Install Python dependencies
pip install -r requirements.txt

# Start streaming events to Kafka
python kafka_producer.py `
    --csv-path ../data/logistics_data.csv `
    --bootstrap-servers localhost:9092 `
    --topic logistics-events `
    --delay 0.1 `
    --batch-size 10 `
    --loops 3
```

### Step 7: View Real-Time Results

```powershell
# Watch Flink TaskManager logs for alerts
docker logs -f taskmanager
```

---

## Web UIs

| Service | URL | Description |
|---------|-----|-------------|
| HDFS NameNode | http://localhost:9870 | HDFS file browser |
| Spark Master | http://localhost:8080 | Spark cluster status |
| Spark Worker | http://localhost:8081 | Worker details |
| Flink Dashboard | http://localhost:8082 | Flink job monitoring |
| Kafka UI | http://localhost:8090 | Kafka topics & messages |

---

## Full Deployment (One-Shot)

### Deploy Everything

```powershell
# From project root directory

# === BATCH LAYER ===
cd batch-layer
docker-compose up -d
Start-Sleep -Seconds 60
docker exec -it namenode hdfs dfsadmin -safemode wait
docker exec -it namenode bash -c "hdfs dfs -mkdir -p /data && hdfs dfs -mkdir -p /output/batch_results && hdfs dfs -put /data/logistics_data.csv /data/"
docker run --rm -v ${PWD}/spark-apps:/app -w /app maven:3.8-openjdk-8 mvn clean package -DskipTests
docker cp spark-apps/target/batch-processing-1.0.0.jar spark-master:/opt/spark-apps/
docker exec -it spark-master spark-submit --class com.logistics.batch.LogisticsBatchProcessor --master spark://spark-master:7077 /opt/spark-apps/batch-processing-1.0.0.jar

# === STREAM LAYER ===
cd ../stream-layer
Copy-Item ../batch-layer/data/logistics_data.csv ./data/
docker-compose up -d
Start-Sleep -Seconds 30
docker run --rm -v ${PWD}/flink-jobs:/app -w /app maven:3.8-openjdk-8 mvn clean package -DskipTests
docker exec jobmanager flink run -c com.logistics.stream.LogisticsStreamProcessor /opt/flink/usrlib/stream-processing-1.0.0.jar --kafka.bootstrap.servers kafka:29092 --kafka.topic logistics-events --window.size 5

# Start producer in new terminal
cd scripts
pip install -r requirements.txt
python kafka_producer.py --csv-path ../data/logistics_data.csv --bootstrap-servers localhost:9092 --topic logistics-events --loops 3
```

---

## Stopping Services

### Stop Batch Layer
```powershell
cd batch-layer
docker-compose down
# To remove volumes: docker-compose down -v
```

### Stop Stream Layer
```powershell
cd stream-layer
docker-compose down
# To remove volumes: docker-compose down -v
```

### Stop Everything
```powershell
cd batch-layer && docker-compose down
cd ../stream-layer && docker-compose down
```

---

## Troubleshooting

### HDFS Safe Mode
```powershell
# Wait for safe mode to end
docker exec -it namenode hdfs dfsadmin -safemode wait
```

### Kafka Connection Failed
```powershell
# Check Kafka is running
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Recreate topics
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --create --topic logistics-events --partitions 3 --replication-factor 1
```

### Flink Job Fails
```powershell
# Check logs
docker logs jobmanager
docker logs taskmanager

# Cancel and resubmit
docker exec jobmanager flink list
docker exec jobmanager flink cancel <job-id>
```

### Memory Issues
Edit `docker-compose.yml` and increase memory:
```yaml
environment:
  - SPARK_WORKER_MEMORY=4g
```

---

## Container Summary

| Layer | Container | Port | Purpose |
|-------|-----------|------|---------|
| Batch | namenode | 9870, 9000 | HDFS NameNode |
| Batch | datanode | — | HDFS DataNode |
| Batch | spark-master | 8080, 7077 | Spark Master |
| Batch | spark-worker | 8081 | Spark Worker |
| Stream | zookeeper | 2181 | Kafka coordination |
| Stream | kafka | 9092, 29092 | Message broker |
| Stream | kafka-ui | 8090 | Kafka web UI |
| Stream | jobmanager | 8082 | Flink JobManager |
| Stream | taskmanager | — | Flink TaskManager |

**Total: 9 Docker containers**

---

## Team

- **Youssef Araby** (251000950)
- **Rodaina Hebishy** (251000948)
- **Micheal Atef** (251000773)
- **Yousef Hazem** (251000657)

**Course:** Big Data Analytics | January 2026
