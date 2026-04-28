package com.adtech.consumer;

import com.adtech.streams.AggregateResult;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

/**
 * Kafka Deserializer for AggregateResult.
 *
 * Registered via ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG so the
 * KafkaConsumer can instantiate it without constructor arguments.
 *
 * Produces null for null payloads (tombstone records) -- the consumer
 * service skips those gracefully.
 */
public class AggregateResultDeserializer implements Deserializer<AggregateResult> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public AggregateResult deserialize(String topic, byte[] data) {
        if (data == null) return null;
        try {
            return MAPPER.readValue(data, AggregateResult.class);
        } catch (Exception e) {
            throw new SerializationException(
                    "Failed to deserialise AggregateResult from topic=" + topic, e);
        }
    }
}
