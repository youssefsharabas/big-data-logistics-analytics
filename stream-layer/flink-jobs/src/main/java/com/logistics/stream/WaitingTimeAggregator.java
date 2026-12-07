package com.logistics.stream;

import org.apache.flink.api.common.functions.AggregateFunction;

/**
 * Task 2: Tumbling Window Aggregation Function for Waiting Time.
 * 
 * Calculates the average Waiting_Time per Asset_ID within each 5-minute window.
 * Uses Flink's AggregateFunction for efficient incremental aggregation.
 * 
 * Accumulator tracks:
 * - Sum of waiting times
 * - Count of events
 * - Asset ID for the window
 */
public class WaitingTimeAggregator 
        implements AggregateFunction<LogisticsEvent, WaitingTimeAccumulator, WaitingTimeResult> {

    private static final long serialVersionUID = 1L;

    /**
     * Create a new accumulator for a new window.
     */
    @Override
    public WaitingTimeAccumulator createAccumulator() {
        return new WaitingTimeAccumulator();
    }

    /**
     * Add an event to the accumulator.
     */
    @Override
    public WaitingTimeAccumulator add(LogisticsEvent event, WaitingTimeAccumulator acc) {
        // Set asset ID if not already set
        if (acc.getAssetId() == null) {
            acc.setAssetId(event.getAssetId());
        }
        
        // Add waiting time to sum
        Double waitingTime = event.getWaitingTime();
        if (waitingTime != null) {
            acc.addWaitingTime(waitingTime);
        }
        
        return acc;
    }

    /**
     * Get the result from the accumulator.
     * Window times will be set by the WindowFunction wrapper.
     */
    @Override
    public WaitingTimeResult getResult(WaitingTimeAccumulator acc) {
        double average = acc.getCount() > 0 
            ? acc.getSum() / acc.getCount() 
            : 0.0;
        
        return new WaitingTimeResult(
            acc.getAssetId(),
            average,
            acc.getCount(),
            0L, // Window start - will be set by ProcessWindowFunction
            0L  // Window end - will be set by ProcessWindowFunction
        );
    }

    /**
     * Merge two accumulators (for session windows or when combining).
     */
    @Override
    public WaitingTimeAccumulator merge(WaitingTimeAccumulator a, WaitingTimeAccumulator b) {
        WaitingTimeAccumulator merged = new WaitingTimeAccumulator();
        merged.setAssetId(a.getAssetId() != null ? a.getAssetId() : b.getAssetId());
        merged.setSum(a.getSum() + b.getSum());
        merged.setCount(a.getCount() + b.getCount());
        return merged;
    }
}

/**
 * Accumulator class for tracking sum and count during aggregation.
 */
class WaitingTimeAccumulator implements java.io.Serializable {
    
    private static final long serialVersionUID = 1L;
    
    private String assetId;
    private double sum;
    private long count;

    public WaitingTimeAccumulator() {
        this.sum = 0.0;
        this.count = 0;
    }

    public void addWaitingTime(double waitingTime) {
        this.sum += waitingTime;
        this.count++;
    }

    public String getAssetId() {
        return assetId;
    }

    public void setAssetId(String assetId) {
        this.assetId = assetId;
    }

    public double getSum() {
        return sum;
    }

    public void setSum(double sum) {
        this.sum = sum;
    }

    public long getCount() {
        return count;
    }

    public void setCount(long count) {
        this.count = count;
    }
}
