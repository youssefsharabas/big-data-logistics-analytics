package com.logistics.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * JSON Deserializer for LogisticsEvent.
 * 
 * Deserializes JSON messages from Kafka into LogisticsEvent POJOs.
 * Handles malformed JSON gracefully with error logging.
 */
public class LogisticsEventDeserializer implements KafkaRecordDeserializationSchema<LogisticsEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(LogisticsEventDeserializer.class);

    private transient ObjectMapper objectMapper;

    private void initializeObjectMapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
            objectMapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
            objectMapper.configure(DeserializationFeature.ACCEPT_EMPTY_STRING_AS_NULL_OBJECT, true);
        }
    }

    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<LogisticsEvent> out) throws IOException {
        initializeObjectMapper();
        
        byte[] message = record.value();
        
        if (message == null || message.length == 0) {
            LOG.warn("Received null or empty message");
            return;
        }

        try {
            LogisticsEvent event = objectMapper.readValue(message, LogisticsEvent.class);
            
            // Validate essential fields
            if (event.getAssetId() == null || event.getAssetId().isEmpty()) {
                LOG.warn("Event missing Asset_ID, skipping: {}", new String(message));
                return;
            }

            out.collect(event);
            
        } catch (IOException e) {
            LOG.error("Failed to deserialize message: {}, error: {}", 
                     new String(message), e.getMessage());
            // Skip malformed messages instead of failing the job
        }
    }

    @Override
    public TypeInformation<LogisticsEvent> getProducedType() {
        return TypeInformation.of(LogisticsEvent.class);
    }
}
