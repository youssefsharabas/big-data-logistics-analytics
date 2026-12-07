package com.logistics.stream;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

/**
 * ProcessWindowFunction to add window metadata to aggregation results.
 * 
 * This function wraps the aggregation result and adds window start/end times.
 * Used together with WaitingTimeAggregator for incremental aggregation.
 */
public class WaitingTimeWindowFunction 
        extends ProcessWindowFunction<WaitingTimeResult, WaitingTimeResult, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(String key, Context context, 
                       Iterable<WaitingTimeResult> elements, 
                       Collector<WaitingTimeResult> out) throws Exception {
        
        // Get the aggregated result
        WaitingTimeResult result = elements.iterator().next();
        
        // Set window times from context
        result.setWindowStart(context.window().getStart());
        result.setWindowEnd(context.window().getEnd());
        
        // Emit the complete result
        out.collect(result);
    }
}
