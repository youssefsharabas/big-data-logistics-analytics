package com.logistics.stream;

import java.io.Serializable;
import java.time.Instant;

/**
 * Result model for Task 2: Real-Time Waiting Time Average.
 * 
 * Represents the 5-minute tumbling window average Waiting_Time per Asset_ID.
 */
public class WaitingTimeResult implements Serializable {
    
    private static final long serialVersionUID = 1L;

    private String assetId;
    private double averageWaitingTime;
    private long eventCount;
    private long windowStart;
    private long windowEnd;
    private String windowStartFormatted;
    private String windowEndFormatted;

    // Default constructor
    public WaitingTimeResult() {}

    // Full constructor
    public WaitingTimeResult(String assetId, double averageWaitingTime, long eventCount, 
                             long windowStart, long windowEnd) {
        this.assetId = assetId;
        this.averageWaitingTime = averageWaitingTime;
        this.eventCount = eventCount;
        this.windowStart = windowStart;
        this.windowEnd = windowEnd;
        this.windowStartFormatted = Instant.ofEpochMilli(windowStart).toString();
        this.windowEndFormatted = Instant.ofEpochMilli(windowEnd).toString();
    }

    // Getters and Setters
    public String getAssetId() {
        return assetId;
    }

    public void setAssetId(String assetId) {
        this.assetId = assetId;
    }

    public double getAverageWaitingTime() {
        return averageWaitingTime;
    }

    public void setAverageWaitingTime(double averageWaitingTime) {
        this.averageWaitingTime = averageWaitingTime;
    }

    public long getEventCount() {
        return eventCount;
    }

    public void setEventCount(long eventCount) {
        this.eventCount = eventCount;
    }

    public long getWindowStart() {
        return windowStart;
    }

    public void setWindowStart(long windowStart) {
        this.windowStart = windowStart;
        this.windowStartFormatted = Instant.ofEpochMilli(windowStart).toString();
    }

    public long getWindowEnd() {
        return windowEnd;
    }

    public void setWindowEnd(long windowEnd) {
        this.windowEnd = windowEnd;
        this.windowEndFormatted = Instant.ofEpochMilli(windowEnd).toString();
    }

    public String getWindowStartFormatted() {
        return windowStartFormatted;
    }

    public String getWindowEndFormatted() {
        return windowEndFormatted;
    }

    @Override
    public String toString() {
        return String.format(
            "╔══════════════════════════════════════════════════════════════╗%n" +
            "║  📊 WAITING TIME RESULT (5-min Window)                       ║%n" +
            "╠══════════════════════════════════════════════════════════════╣%n" +
            "║  Asset ID: %-48s ║%n" +
            "║  Avg Waiting Time: %-41.2f ║%n" +
            "║  Event Count: %-46d ║%n" +
            "║  Window: %s - %s%n" +
            "╚══════════════════════════════════════════════════════════════╝",
            assetId, averageWaitingTime, eventCount, 
            windowStartFormatted, windowEndFormatted
        );
    }
}
