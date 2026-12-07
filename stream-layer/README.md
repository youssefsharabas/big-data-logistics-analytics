# Part B: Stream Processing Layer

## Real-Time & Batch Logistics Performance Analysis

This project implements **Part B: Stream Processing Layer** for real-time monitoring and alerting using Apache Kafka and Apache Flink.

---

## 🏗️ Architecture Overview

```
┌─────────────────┐     ┌─────────────┐     ┌─────────────────────────────────┐
│   CSV Dataset   │────▶│   Kafka     │────▶│   Apache Flink                  │
│   (Producer)    │     │   Topic     │     │   ┌──────────────────────────┐  │
│                 │     │             │     │   │ Task 2: Tumbling Window  │  │
│  logistics.csv  │     │ logistics-  │     │   │ (5-min avg Waiting_Time) │  │
│                 │     │ events      │     │   └──────────────────────────┘  │
└─────────────────┘     └─────────────┘     │   ┌──────────────────────────┐  │
                                            │   │ Task 3: ProcessFunction  │  │
                                            │   │ (High-Traffic Alerting)  │  │
                                            │   └──────────────────────────┘  │
                                            │   ┌──────────────────────────┐  │
                                            │   │ Task 4: Print Sink       │  │
                                            │   │ (Stream Result Export)   │  │
                                            │   └──────────────────────────┘  │
                                            └─────────────────────────────────┘
```

---

## 📋 Mandatory Deliverables

| Task | Description | Status |
|------|-------------|--------|
| **Task 1** | Stream Simulation - Kafka Producer sends simulated events | ✅ |
| **Task 2** | 5-minute Tumbling Window average Waiting_Time per Asset_ID | ✅ |
| **Task 3** | High-Traffic Alerting with ProcessFunction and State Management | ✅ |
| **Task 4** | Stream Result Storage/Export using Print Sink | ✅ |

---

## 🛠️ Technologies Used

- **Java 8** - Programming language
- **Apache Kafka 7.3.0** - Message broker for stream ingestion
- **Apache Flink 1.14.4** - Stream processing engine
- **Docker & Docker Compose** - Containerization
- **Maven 3.8** - Build tool

---

## 📁 Project Structure

```
stream-layer/
├── docker-compose.yml           # Docker services (Kafka, Zookeeper, Flink)
├── README.md                    # This file
├── data/
│   └── logistics_data.csv       # Dataset (copy from batch-layer)
├── scripts/
│   ├── kafka_producer.py        # Task 1: Stream simulation producer
│   └── requirements.txt         # Python dependencies
└── flink-jobs/
    ├── pom.xml                  # Maven configuration
    ├── target/
    │   └── stream-processing-1.0.0.jar
    └── src/main/java/com/logistics/stream/
        ├── LogisticsStreamProcessor.java    # Main Flink job
        ├── LogisticsEvent.java              # Event data model
        ├── LogisticsEventDeserializer.java  # Kafka JSON deserializer
        ├── WaitingTimeAggregator.java       # Tumbling window aggregator
        ├── WaitingTimeWindowFunction.java   # Window metadata function
        ├── WaitingTimeResult.java           # Task 2 result model
        ├── HighTrafficAlertFunction.java    # Task 3 ProcessFunction
        └── TrafficAlert.java                # Task 3 alert model
```

---

## 🚀 Quick Start

### Prerequisites

- Docker & Docker Compose
- Python 3.x with pip
- Maven 3.8+ (or use Docker for building)

### Step 1: Copy Dataset

```bash
# Copy dataset from batch-layer (if exists) or download
cp ../batch-layer/data/logistics_data.csv ./data/
```

### Step 2: Start Docker Services

```bash
cd stream-layer

# Start all services (Zookeeper, Kafka, Flink)
docker-compose up -d

# Wait for services to be ready (about 30 seconds)
docker-compose ps

# Check Kafka topics were created
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### Step 3: Build Flink Application

```bash
cd flink-jobs

# Option 1: Build with local Maven
mvn clean package -DskipTests

# Option 2: Build with Docker Maven
docker run --rm -v ${PWD}:/app -w /app maven:3.8-openjdk-8 mvn clean package -DskipTests

# Copy JAR to Flink (already mounted in docker-compose)
ls target/stream-processing-1.0.0.jar
```

### Step 4: Submit Flink Job

```bash
# Submit job to Flink cluster
docker exec jobmanager flink run \
    -c com.logistics.stream.LogisticsStreamProcessor \
    /opt/flink/usrlib/stream-processing-1.0.0.jar \
    --kafka.bootstrap.servers kafka:29092 \
    --kafka.topic logistics-events \
    --window.size 5
```

### Step 5: Start Kafka Producer (Stream Simulation)

```bash
cd scripts

# Install Python dependencies
pip install -r requirements.txt

# Run producer (sends events to Kafka)
python kafka_producer.py \
    --csv-path ../data/logistics_data.csv \
    --bootstrap-servers localhost:9092 \
    --topic logistics-events \
    --delay 0.1 \
    --batch-size 10 \
    --loops 3
```

### Step 6: View Results

```bash
# View Flink TaskManager logs for results
docker logs -f taskmanager

# Or view Flink Web UI
# Open: http://localhost:8081
```

---

## 🌐 Web UIs

| Service | URL | Description |
|---------|-----|-------------|
| **Flink Dashboard** | http://localhost:8081 | Job management and monitoring |
| **Kafka UI** | http://localhost:8090 | Kafka topics and messages |

---

## 📊 Expected Output

### Task 2: Waiting Time Results (5-min Window)

```
╔══════════════════════════════════════════════════════════════╗
║  📊 WAITING TIME RESULT (5-min Window)                       ║
╠══════════════════════════════════════════════════════════════╣
║  Asset ID: Truck_1                                           ║
║  Avg Waiting Time: 32.45                                     ║
║  Event Count: 15                                             ║
║  Window: 2026-01-21T10:00:00Z - 2026-01-21T10:05:00Z         ║
╚══════════════════════════════════════════════════════════════╝
```

### Task 3: High-Traffic Alerts

```
╔══════════════════════════════════════════════════════════════╗
║  🚨🚨🚨 HIGH-TRAFFIC ALERT 🚨🚨🚨                            ║
╠══════════════════════════════════════════════════════════════╣
║  🚛 Asset ID: Truck_5                                        ║
║  🚦 Traffic Status: Heavy                                    ║
║  📦 Shipment Status: In Transit                              ║
║  📍 Location: (34.0522, -118.2437)                           ║
║  ⏱️  Waiting Time: 45.00                                      ║
║  🔄 Consecutive Alerts: 3                                    ║
║  ⚡ Severity: HIGH                                           ║
║  🕐 Alert Time: 2026-01-21T10:02:15Z                         ║
╚══════════════════════════════════════════════════════════════╝
```

---

## 🔧 Configuration Options

### Kafka Producer

| Parameter | Default | Description |
|-----------|---------|-------------|
| `--csv-path` | `./data/logistics_data.csv` | Path to CSV file |
| `--bootstrap-servers` | `localhost:9092` | Kafka brokers |
| `--topic` | `logistics-events` | Kafka topic |
| `--delay` | `0.1` | Delay between batches (seconds) |
| `--batch-size` | `10` | Messages per batch |
| `--continuous` | `false` | Loop continuously |
| `--loops` | `1` | Number of loops |

### Flink Job

| Parameter | Default | Description |
|-----------|---------|-------------|
| `--kafka.bootstrap.servers` | `kafka:29092` | Kafka brokers (inside Docker) |
| `--kafka.topic` | `logistics-events` | Kafka topic |
| `--kafka.group.id` | `logistics-consumer-group` | Consumer group |
| `--window.size` | `5` | Tumbling window size (minutes) |

---

## 🧪 Testing

### Run Producer with Continuous Mode

```bash
# Continuous streaming for testing
python kafka_producer.py --continuous --delay 0.5
```

### View Kafka Messages

```bash
# Consume messages from topic
docker exec kafka kafka-console-consumer \
    --bootstrap-server localhost:9092 \
    --topic logistics-events \
    --from-beginning
```

### Check Flink Job Status

```bash
# List running jobs
docker exec jobmanager flink list

# Cancel a job
docker exec jobmanager flink cancel <job-id>
```

---

## 🛑 Stop Services

```bash
# Stop all containers
docker-compose down

# Stop and remove volumes
docker-compose down -v
```

---

## 🔍 Troubleshooting

### Kafka Connection Issues

```bash
# Check Kafka is running
docker exec kafka kafka-broker-api-versions --bootstrap-server localhost:9092

# Check topic exists
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic logistics-events
```

### Flink Job Failures

```bash
# Check JobManager logs
docker logs jobmanager

# Check TaskManager logs
docker logs taskmanager
```

### Build Issues

```bash
# Clean and rebuild
cd flink-jobs
mvn clean package -DskipTests -U
```

---

## 📝 Implementation Notes

### Task 2: Tumbling Window Implementation

- Uses `TumblingProcessingTimeWindows.of(Time.minutes(5))`
- Keyed by `Asset_ID` for per-asset aggregation
- Incremental aggregation with `AggregateFunction` + `ProcessWindowFunction`

### Task 3: ProcessFunction with State Management

- Implements `KeyedProcessFunction` for stateful processing
- Uses `ValueState<Integer>` to track consecutive alerts
- Timer-based state cleanup (30-minute TTL)
- Severity escalation: MEDIUM → HIGH → CRITICAL

### Task 4: Print Sink

- Outputs to stdout for monitoring
- Can be extended to database connector or dashboard

---

## 📄 License

This project is for educational purposes as part of the Real-Time & Batch Logistics Performance Analysis assignment.
