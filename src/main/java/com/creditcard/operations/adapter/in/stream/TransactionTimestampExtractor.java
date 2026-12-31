package com.creditcard.operations.adapter.in.stream;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.streams.processor.TimestampExtractor;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.time.OffsetDateTime;
import java.util.Objects;

public class TransactionTimestampExtractor implements TimestampExtractor {

    private final ObjectMapper objectMapper;

    public TransactionTimestampExtractor(ObjectMapper objectMapper) {
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
    }

    @Override
    public long extract(ConsumerRecord<Object, Object> record, long partitionTime) {
        if (record.value() instanceof byte[] payload && payload.length > 0) {
            try {
                JsonNode root = objectMapper.readTree(payload);
                JsonNode tsNode = root != null ? root.get("timestamp") : null;
                if (tsNode != null && tsNode.isString()) {
                    return OffsetDateTime.parse(tsNode.asString()).toInstant().toEpochMilli();
                }
            } catch (RuntimeException ignored) {
                // Fall back to record timestamp so poison pills reach the processor and route to DLT.
            }
        }
        return record.timestamp() >= 0 ? record.timestamp() : partitionTime;
    }
}
