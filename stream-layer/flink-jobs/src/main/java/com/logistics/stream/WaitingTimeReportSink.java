package com.logistics.stream;

import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.apache.flink.configuration.Configuration;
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
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Report Generator Sink for Waiting Time Window Results
 * 
 * This sink collects window results and generates periodic reports.
 */
public class WaitingTimeReportSink extends RichSinkFunction<WaitingTimeResult> {
    
    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(WaitingTimeReportSink.class);
    
    // Static collections to accumulate window results
    private static final List<String> windowResults = java.util.Collections.synchronizedList(new ArrayList<>());
    private static final AtomicInteger totalWindows = new AtomicInteger(0);
    private static final AtomicLong totalEvents = new AtomicLong(0);
    private static final ConcurrentHashMap<String, Double> assetAvgWaitingTimes = new ConcurrentHashMap<>();
    private static final ConcurrentHashMap<String, Long> assetEventCounts = new ConcurrentHashMap<>();
    
    private static String startTime;
    private static final String REPORT_PATH = "/tmp/stream_results";
    private static final int REPORT_INTERVAL = 10;
    
    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
        
        if (startTime == null) {
            startTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        }
        
        File reportDir = new File(REPORT_PATH);
        if (!reportDir.exists()) {
            reportDir.mkdirs();
        }
        
        LOG.info("WaitingTimeReportSink initialized");
    }
    
    @Override
    public void invoke(WaitingTimeResult result, Context context) throws Exception {
        // Log window result
        String resultLine = String.format("[Window: %s - %s] Asset: %s | Avg Waiting Time: %.2f min | Events: %d",
                result.getWindowStart(),
                result.getWindowEnd(),
                result.getAssetId(),
                result.getAverageWaitingTime(),
                result.getEventCount());
        
        windowResults.add(resultLine);
        
        int windows = totalWindows.incrementAndGet();
        totalEvents.addAndGet(result.getEventCount());
        
        // Update running averages per asset
        assetAvgWaitingTimes.merge(result.getAssetId(), result.getAverageWaitingTime(), 
                (old, newVal) -> (old + newVal) / 2);
        assetEventCounts.merge(result.getAssetId(), result.getEventCount(), Long::sum);
        
        // Generate report periodically
        if (windows % REPORT_INTERVAL == 0) {
            generateWindowReport();
        }
        
        // Append to log file
        appendToWindowLog(resultLine);
    }
    
    private void appendToWindowLog(String line) {
        try {
            File logFile = new File(REPORT_PATH + "/waiting_time_windows.log");
            try (PrintWriter pw = new PrintWriter(new FileWriter(logFile, true))) {
                pw.println(line);
            }
        } catch (Exception e) {
            LOG.warn("Could not append to window log: {}", e.getMessage());
        }
    }
    
    @Override
    public void close() throws Exception {
        generateWindowReport();
        super.close();
    }
    
    private void generateWindowReport() {
        String endTime = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
        
        StringBuilder report = new StringBuilder();
        report.append("==========================================================================\n");
        report.append("                    WAITING TIME WINDOW RESULTS REPORT\n");
        report.append("==========================================================================\n\n");
        report.append("Report Generated: ").append(endTime).append("\n");
        report.append("Window Size: 5 minutes (Tumbling)\n");
        report.append("Start Time: ").append(startTime).append("\n\n");
        
        report.append("STATISTICS:\n");
        report.append("--------------------------------------------------\n");
        report.append(String.format("Total Windows Processed:   %d\n", totalWindows.get()));
        report.append(String.format("Total Events Processed:    %d\n", totalEvents.get()));
        report.append("\n");
        
        report.append("AVERAGE WAITING TIME BY ASSET:\n");
        report.append("--------------------------------------------------\n");
        report.append(String.format("%-15s %-20s %-15s\n", "Asset_ID", "Avg_Wait_Time(min)", "Total_Events"));
        report.append("--------------------------------------------------\n");
        
        assetAvgWaitingTimes.forEach((asset, avgTime) -> {
            Long eventCount = assetEventCounts.getOrDefault(asset, 0L);
            report.append(String.format("%-15s %-20.2f %-15d\n", asset, avgTime, eventCount));
        });
        
        report.append("\nRECENT WINDOW RESULTS (Last 10):\n");
        report.append("--------------------------------------------------------------------------------\n");
        
        int startIdx = Math.max(0, windowResults.size() - 10);
        for (int i = startIdx; i < windowResults.size(); i++) {
            report.append(windowResults.get(i)).append("\n");
        }
        
        report.append("\n==========================================================================\n");
        
        // Save report
        try {
            File reportFile = new File(REPORT_PATH + "/WAITING_TIME_REPORT.txt");
            try (PrintWriter pw = new PrintWriter(new FileWriter(reportFile))) {
                pw.print(report.toString());
            }
            LOG.info("Waiting time report saved: {} windows processed", totalWindows.get());
        } catch (Exception e) {
            LOG.error("Error saving waiting time report: {}", e.getMessage());
        }
    }
}
