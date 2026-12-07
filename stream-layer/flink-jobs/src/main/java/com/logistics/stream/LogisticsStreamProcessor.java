package com.logistics.stream;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Part B: Stream Processing Layer - Main Flink Job
 * 
 * Real-Time Logistics Performance Analysis using Apache Flink.
 * 
 * Implements:
 * - Task 2: Real-Time Waiting Time (5-minute tumbling window average per Asset_ID)
 * - Task 3: High-Traffic Alerting (Traffic_Status="Heavy" AND Shipment_Status="In Transit")
 * - Task 4: Stream Result Storage/Export (Print Sink)
 * 
 * Usage:
 *   flink run -c com.logistics.stream.LogisticsStreamProcessor stream-processing-1.0.0.jar \
 *       --kafka.bootstrap.servers kafka:29092 \
 *       --kafka.topic logistics-events \
 *       --kafka.group.id logistics-consumer-group \
 *       --window.size 5
 */
public class LogisticsStreamProcessor {

    private static final Logger LOG = LoggerFactory.getLogger(LogisticsStreamProcessor.class);

    // Default configuration
    private static final String DEFAULT_KAFKA_SERVERS = "kafka:29092";
    private static final String DEFAULT_KAFKA_TOPIC = "logistics-events";
    private static final String DEFAULT_CONSUMER_GROUP = "logistics-consumer-group";
    private static final int DEFAULT_WINDOW_SIZE_MINUTES = 5;

    public static void main(String[] args) throws Exception {
        
        // Parse command-line parameters
        ParameterTool params = ParameterTool.fromArgs(args);
        
        String kafkaBootstrapServers = params.get("kafka.bootstrap.servers", DEFAULT_KAFKA_SERVERS);
        String kafkaTopic = params.get("kafka.topic", DEFAULT_KAFKA_TOPIC);
        String consumerGroup = params.get("kafka.group.id", DEFAULT_CONSUMER_GROUP);
        int windowSizeMinutes = params.getInt("window.size", DEFAULT_WINDOW_SIZE_MINUTES);

        // Print banner
        printBanner(kafkaBootstrapServers, kafkaTopic, windowSizeMinutes);

        // ============================================================
        // 1. Set up Flink Streaming Environment
        // ============================================================
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Configure checkpointing for fault tolerance
        env.enableCheckpointing(60000); // Checkpoint every 60 seconds
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(30000);
        env.getCheckpointConfig().setCheckpointTimeout(120000);
        
        // Make parameters available to all operators
        env.getConfig().setGlobalJobParameters(params);

        LOG.info("Flink environment initialized with checkpointing enabled");

        // ============================================================
        // 2. Create Kafka Source (Task 1 Consumer Side)
        // ============================================================
        KafkaSource<LogisticsEvent> kafkaSource = KafkaSource.<LogisticsEvent>builder()
                .setBootstrapServers(kafkaBootstrapServers)
                .setTopics(kafkaTopic)
                .setGroupId(consumerGroup)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setDeserializer(new LogisticsEventDeserializer())
                .build();

        LOG.info("Kafka source configured: servers={}, topic={}, group={}", 
                kafkaBootstrapServers, kafkaTopic, consumerGroup);

        // Create source stream with watermarks (using processing time)
        DataStream<LogisticsEvent> logisticsStream = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Logistics Events"
        );

        // Filter out null events (from deserialization errors)
        SingleOutputStreamOperator<LogisticsEvent> validEvents = logisticsStream
                .filter(event -> event != null)
                .name("Filter Valid Events");

        // ============================================================
        // Task 2: Real-Time Waiting Time
        // 5-minute tumbling window average Waiting_Time per Asset_ID
        // ============================================================
        LOG.info("Setting up Task 2: Real-Time Waiting Time ({}min tumbling window)", 
                windowSizeMinutes);

        SingleOutputStreamOperator<WaitingTimeResult> waitingTimeResults = validEvents
                // Key by Asset_ID for per-asset aggregation
                .keyBy(LogisticsEvent::getAssetId)
                // Apply 5-minute tumbling processing time window
                .window(TumblingProcessingTimeWindows.of(Time.minutes(windowSizeMinutes)))
                // Aggregate with incremental aggregation + window function
                .aggregate(
                    new WaitingTimeAggregator(),
                    new WaitingTimeWindowFunction()
                )
                .name("Waiting Time 5-min Tumbling Window");

        // ============================================================
        // Task 3: High-Traffic Alerting
        // Alert when Traffic_Status="Heavy" AND Shipment_Status="In Transit"
        // Uses ProcessFunction with state management
        // ============================================================
        LOG.info("Setting up Task 3: High-Traffic Alerting with state management");

        SingleOutputStreamOperator<TrafficAlert> trafficAlerts = validEvents
                // Key by Asset_ID for stateful processing
                .keyBy(LogisticsEvent::getAssetId)
                // Apply ProcessFunction with state management
                .process(new HighTrafficAlertFunction())
                .name("High Traffic Alert Detection");

        // ============================================================
        // Task 4: Stream Result Storage / Export
        // Output to Print Sink for monitoring/dashboarding
        // ============================================================
        LOG.info("Setting up Task 4: Stream Result Output (Print Sink)");

        // Print waiting time results
        waitingTimeResults
                .map(result -> {
                    LOG.info("📊 Waiting Time Result: Asset={}, AvgWait={:.2f}, Count={}", 
                            result.getAssetId(), result.getAverageWaitingTime(), result.getEventCount());
                    return result;
                })
                .print("WAITING_TIME_RESULT")
                .name("Print Waiting Time Results");

        // Add Waiting Time Report Sink for automatic report generation
        waitingTimeResults
                .addSink(new WaitingTimeReportSink())
                .name("Waiting Time Report Generator");

        // Print traffic alerts
        trafficAlerts
                .map(alert -> {
                    LOG.warn("🚨 Traffic Alert: Asset={}, Severity={}, ConsecutiveAlerts={}", 
                            alert.getAssetId(), alert.getSeverity(), alert.getConsecutiveAlerts());
                    return alert;
                })
                .print("TRAFFIC_ALERT")
                .name("Print Traffic Alerts");

        // Add Traffic Alert Report Sink for automatic report generation
        trafficAlerts
                .addSink(new ReportGeneratorSink())
                .name("Traffic Alert Report Generator");

        // ============================================================
        // Execute the Flink Job
        // ============================================================
        LOG.info("Starting Flink job execution...");
        
        env.execute("Logistics Real-Time Stream Processing");
    }

    /**
     * Print startup banner with configuration.
     */
    private static void printBanner(String kafkaServers, String topic, int windowSize) {
        System.out.println();
        System.out.println("╔══════════════════════════════════════════════════════════════════════╗");
        System.out.println("║     🚚 LOGISTICS STREAM PROCESSING PIPELINE - FLINK                  ║");
        System.out.println("╠══════════════════════════════════════════════════════════════════════╣");
        System.out.println("║  Part B: Real-Time Monitoring Layer                                  ║");
        System.out.println("╠══════════════════════════════════════════════════════════════════════╣");
        System.out.println("║  Tasks:                                                              ║");
        System.out.println("║    ✅ Task 2: Real-Time Waiting Time (Tumbling Window)               ║");
        System.out.println("║    ✅ Task 3: High-Traffic Alerting (ProcessFunction + State)        ║");
        System.out.println("║    ✅ Task 4: Stream Result Export (Print Sink)                      ║");
        System.out.println("╠══════════════════════════════════════════════════════════════════════╣");
        System.out.println(String.format("║  Kafka Servers: %-52s ║", kafkaServers));
        System.out.println(String.format("║  Kafka Topic: %-54s ║", topic));
        System.out.println(String.format("║  Window Size: %-54s ║", windowSize + " minutes"));
        System.out.println("╚══════════════════════════════════════════════════════════════════════╝");
        System.out.println();
    }
}
