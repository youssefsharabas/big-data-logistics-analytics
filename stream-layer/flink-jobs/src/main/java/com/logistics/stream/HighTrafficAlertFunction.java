package com.logistics.stream;

import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Task 3: High-Traffic Alerting with State Management.
 * 
 * This ProcessFunction implements stateful alert detection:
 * - Triggers alert when Traffic_Status = "Heavy" AND Shipment_Status = "In Transit"
 * - Uses Flink state management to track consecutive alerts per Asset_ID
 * - Implements severity escalation based on alert count and waiting time
 * 
 * State Management:
 * - ValueState<Integer> tracks consecutive alert count per key (Asset_ID)
 * - State is automatically managed by Flink for fault tolerance
 * - Timer-based state cleanup to prevent memory leaks
 */
public class HighTrafficAlertFunction 
        extends KeyedProcessFunction<String, LogisticsEvent, TrafficAlert> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(HighTrafficAlertFunction.class);
    
    // State TTL: Clear state after 30 minutes of inactivity
    private static final long STATE_TTL_MS = 30 * 60 * 1000;
    
    // Flink managed state for tracking consecutive alerts
    private transient ValueState<Integer> consecutiveAlertState;
    private transient ValueState<Long> lastAlertTimestampState;

    @Override
    public void open(Configuration parameters) throws Exception {
        // Initialize state descriptors
        ValueStateDescriptor<Integer> alertCountDescriptor = 
            new ValueStateDescriptor<>("consecutiveAlerts", Types.INT);
        consecutiveAlertState = getRuntimeContext().getState(alertCountDescriptor);
        
        ValueStateDescriptor<Long> timestampDescriptor = 
            new ValueStateDescriptor<>("lastAlertTimestamp", Types.LONG);
        lastAlertTimestampState = getRuntimeContext().getState(timestampDescriptor);
        
        LOG.info("HighTrafficAlertFunction initialized with state management");
    }

    @Override
    public void processElement(LogisticsEvent event, Context ctx, Collector<TrafficAlert> out) 
            throws Exception {
        
        // Check for high-traffic alert condition
        // Condition: Traffic_Status = "Heavy" AND Shipment_Status = "In Transit"
        if (event.isHighTrafficAlert()) {
            
            // Get current state
            Integer currentCount = consecutiveAlertState.value();
            if (currentCount == null) {
                currentCount = 0;
            }
            
            // Increment consecutive alert count
            int newCount = currentCount + 1;
            consecutiveAlertState.update(newCount);
            
            // Update last alert timestamp
            long currentTime = ctx.timerService().currentProcessingTime();
            lastAlertTimestampState.update(currentTime);
            
            // Create and emit alert
            TrafficAlert alert = new TrafficAlert(event, newCount);
            out.collect(alert);
            
            // Log the alert
            LOG.warn("🚨 HIGH-TRAFFIC ALERT: Asset={}, Traffic={}, Shipment={}, " +
                    "WaitingTime={}, ConsecutiveAlerts={}, Severity={}",
                    event.getAssetId(),
                    event.getTrafficStatus(),
                    event.getShipmentStatus(),
                    event.getWaitingTime(),
                    newCount,
                    alert.getSeverity());
            
            // Register timer for state cleanup
            ctx.timerService().registerProcessingTimeTimer(currentTime + STATE_TTL_MS);
            
        } else {
            // Reset consecutive alert count when condition is not met
            Integer currentCount = consecutiveAlertState.value();
            if (currentCount != null && currentCount > 0) {
                LOG.info("Traffic condition normalized for Asset={}, resetting alert count from {}",
                        event.getAssetId(), currentCount);
                consecutiveAlertState.clear();
                lastAlertTimestampState.clear();
            }
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<TrafficAlert> out) 
            throws Exception {
        
        // Check if state should be cleaned up
        Long lastAlertTime = lastAlertTimestampState.value();
        
        if (lastAlertTime != null) {
            long timeSinceLastAlert = timestamp - lastAlertTime;
            
            if (timeSinceLastAlert >= STATE_TTL_MS) {
                // Clear stale state
                LOG.info("Clearing stale alert state for key={}, idle for {}ms",
                        ctx.getCurrentKey(), timeSinceLastAlert);
                consecutiveAlertState.clear();
                lastAlertTimestampState.clear();
            } else {
                // Re-register timer if state is still active
                ctx.timerService().registerProcessingTimeTimer(lastAlertTime + STATE_TTL_MS);
            }
        }
    }
}
