package com.adtech.streams;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Generic JSON Serde backed by Jackson.
 *
 * Usage:
 *   Serde<AdEvent>        eventSerde = JsonSerde.of(AdEvent.class);
 *   Serde<AggregateResult> aggSerde  = JsonSerde.of(AggregateResult.class);
 *
 * Used in Consumed.with(), Grouped.with(), Materialized, and Produced.with()
 * so every hop in the topology uses the same consistent serialisation.
 */
public class JsonSerde<T> implements Serde<T> {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final Class<T> clazz;

    private JsonSerde(Class<T> clazz) {
        this.clazz = clazz;
    }

    public static <T> JsonSerde<T> of(Class<T> clazz) {
        return new JsonSerde<>(clazz);
    }

    @Override
    public Serializer<T> serializer() {
        return (topic, data) -> {
            if (data == null) return null;
            try {
                return MAPPER.writeValueAsBytes(data);
            } catch (Exception e) {
                throw new SerializationException(
                        "Error serialising " + clazz.getSimpleName() + " to topic=" + topic, e);
            }
        };
    }

    @Override
    public Deserializer<T> deserializer() {
        return (topic, data) -> {
            if (data == null) return null;
            try {
                return MAPPER.readValue(data, clazz);
            } catch (Exception e) {
                throw new SerializationException(
                        "Error deserialising " + clazz.getSimpleName() + " from topic=" + topic, e);
            }
        };
    }
}
