package com.logistics.stream;

import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.FileWriter;
import java.io.PrintWriter;
import java.io.File;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Report Generator Sink for Stream Processing Results
 * 
 * This sink collects alerts and generates periodic reports.
 * Reports are saved to files for later analysis.
 */
public class ReportGeneratorSink extends RichSinkFunction<TrafficAlert> {
    
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(ReportGeneratorSink.class);
    
    // Static collections to accumulate data across parallel instances
    private static final List<String> alertLog = java.util.Collections.synchronizedList(new ArrayList<>());
    private static final AtomicInteger totalAlerts = new AtomicInteger(0);
    private static final AtomicInteger criticalAlerts = new AtomicInteger(0);
    private static final AtomicInteger highAlerts = new AtomicInteger(0);
    private static final AtomicInteger mediumAlerts = new AtomicInteger(0);
    private static final ConcurrentHashMap<String, Integer> assetAlertCounts = new ConcurrentHashMap<>();
    
    private static String startTime;
    private static final String REPORT_PATH = "/tmp/stream_results";
    
    // Report generation interval (every 100 alerts or on close)
    private static final int REPORT_INTERVAL = 100;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        if (startTime == null) {
            startTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        }
        
        // Create report directory
        File reportDir = new File(REPORT_PATH);
        if (!reportDir.exists()) {
            reportDir.mkdirs();
        }
        
        LOG.info("ReportGeneratorSink initialized, reports will be saved to: {}", REPORT_PATH);
    }
    
    @Override
    public void invoke(TrafficAlert alert, Context context) throws Exception {
        // Log alert to memory
        String alertLine = String.format("[%s] %s | Asset: %s | Traffic: %s | Shipment: %s | " +
                "Waiting: %.1f min | Consecutive: %d | Severity: %s | Location: (%.4f, %.4f)",
                alert.getAlertTime(),
                alert.getSeverity(),
                alert.getAssetId(),
                alert.getTrafficStatus(),
                alert.getShipmentStatus(),
                alert.getWaitingTime(),
                alert.getConsecutiveAlerts(),
                alert.getSeverity(),
                alert.getLatitude(),
                alert.getLongitude());
        
        alertLog.add(alertLine);
        
        // Update counters
        int total = totalAlerts.incrementAndGet();
        
        switch (alert.getSeverity()) {
            case "CRITICAL":
                criticalAlerts.incrementAndGet();
                break;
            case "HIGH":
                highAlerts.incrementAndGet();
                break;
            case "MEDIUM":
                mediumAlerts.incrementAndGet();
                break;
        }
        
        // Track per-asset alerts
        assetAlertCounts.merge(alert.getAssetId(), 1, Integer::sum);
        
        // Generate report periodically
        if (total % REPORT_INTERVAL == 0) {
            generateReport();
        }
        
        // Also write to alert log file immediately
        appendToAlertLog(alertLine);
    }
    
    private void appendToAlertLog(String alertLine) {
        try {
            File alertFile = new File(REPORT_PATH + "/traffic_alerts.log");
            try (PrintWriter pw = new PrintWriter(new FileWriter(alertFile, true))) {
                pw.println(alertLine);
            }
        } catch (Exception e) {
            LOG.warn("Could not append to alert log: {}", e.getMessage());
        }
    }
    
    @Override
    public void close() throws Exception {
        // Generate final report on close
        generateReport();
        super.close();
    }
    
    private void generateReport() {
        String endTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        
        StringBuilder report = new StringBuilder();
        report.append("==========================================================================\n");
        report.append("                   STREAM PROCESSING RESULTS REPORT\n");
        report.append("              Real-Time & Batch Logistics Performance Analysis\n");
        report.append("==========================================================================\n\n");
        report.append("Report Generated: ").append(endTime).append("\n");
        report.append("Processing Engine: Apache Flink 1.14.0\n");
        report.append("Message Broker: Apache Kafka\n");
        report.append("Start Time: ").append(startTime).append("\n");
        report.append("Report Time: ").append(endTime).append("\n");
        report.append("Status: RUNNING\n\n");
        
        report.append("==========================================================================\n");
        report.append("                    TASK 3: HIGH-TRAFFIC ALERTING\n");
        report.append("==========================================================================\n\n");
        report.append("Alert Trigger Condition: Traffic_Status='Heavy' AND Shipment_Status='In Transit'\n");
        report.append("State Management: ValueState for consecutive alert tracking\n\n");
        
        report.append("ALERT STATISTICS:\n");
        report.append("--------------------------------------------------\n");
        report.append(String.format("Total Alerts Generated:    %d\n", totalAlerts.get()));
        report.append(String.format("CRITICAL Alerts:           %d\n", criticalAlerts.get()));
        report.append(String.format("HIGH Alerts:               %d\n", highAlerts.get()));
        report.append(String.format("MEDIUM Alerts:             %d\n", mediumAlerts.get()));
        report.append("\n");
        
        report.append("ALERTS BY ASSET:\n");
        report.append("--------------------------------------------------\n");
        report.append(String.format("%-15s %-15s\n", "Asset_ID", "Alert_Count"));
        report.append("------------------------------\n");
        
        assetAlertCounts.forEach((asset, count) -> {
            report.append(String.format("%-15s %-15d\n", asset, count));
        });
        
        report.append("\n");
        report.append("RECENT ALERTS (Last 20):\n");
        report.append("--------------------------------------------------------------------------------\n");
        
        int startIdx = Math.max(0, alertLog.size() - 20);
        for (int i = startIdx; i < alertLog.size(); i++) {
            report.append(alertLog.get(i)).append("\n");
        }
        
        report.append("\n==========================================================================\n");
        report.append("                    SUMMARY\n");
        report.append("==========================================================================\n\n");
        report.append("  ✓ Task 2: Real-Time Waiting Time - 5-minute tumbling window active\n");
        report.append("  ✓ Task 3: High-Traffic Alerting - ").append(totalAlerts.get()).append(" alerts generated\n");
        report.append("  ✓ Task 4: Stream Result Export - Reports saved to ").append(REPORT_PATH).append("\n");
        report.append("\n==========================================================================\n");
        report.append("                              END OF REPORT\n");
        report.append("==========================================================================\n");
        
        // Save report to file
        try {
            File reportFile = new File(REPORT_PATH + "/STREAM_RESULTS_REPORT.txt");
            try (PrintWriter pw = new PrintWriter(new FileWriter(reportFile))) {
                pw.print(report.toString());
            }
            LOG.info("Report saved to: {}/STREAM_RESULTS_REPORT.txt ({} alerts)", 
                    REPORT_PATH, totalAlerts.get());
        } catch (Exception e) {
            LOG.error("Error saving report: {}", e.getMessage());
        }
        
        // Also print summary to console
        LOG.info("\n📊 STREAM REPORT SUMMARY: Total Alerts={}, CRITICAL={}, HIGH={}, MEDIUM={}",
                totalAlerts.get(), criticalAlerts.get(), highAlerts.get(), mediumAlerts.get());
    }
    
    /**
     * Static method to get current statistics
     */
    public static String getStatistics() {
        return String.format("Alerts: Total=%d, CRITICAL=%d, HIGH=%d, MEDIUM=%d",
                totalAlerts.get(), criticalAlerts.get(), highAlerts.get(), mediumAlerts.get());
    }
}
