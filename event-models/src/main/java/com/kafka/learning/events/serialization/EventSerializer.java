package com.kafka.learning.events.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.kafka.learning.events.BaseEvent;

import java.io.IOException;
import java.nio.charset.StandardCharsets;

/**
 * Utility class for serializing and deserializing events.
 * Provides consistent JSON serialization configuration across all modules.
 */
public final class EventSerializer {

    private static final ObjectMapper OBJECT_MAPPER = createObjectMapper();

    private EventSerializer() {
        // Utility class
    }

    private static ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        mapper.disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
        mapper.enable(DeserializationFeature.READ_UNKNOWN_ENUM_VALUES_AS_NULL);
        return mapper;
    }

    /**
     * Returns the configured ObjectMapper instance.
     * Use this when you need to customize serialization in specific contexts.
     */
    public static ObjectMapper getObjectMapper() {
        return OBJECT_MAPPER;
    }

    /**
     * Serializes an event to JSON string.
     */
    public static String toJson(BaseEvent event) {
        try {
            return OBJECT_MAPPER.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new EventSerializationException("Failed to serialize event", e);
        }
    }

    /**
     * Serializes an event to JSON bytes.
     */
    public static byte[] toBytes(BaseEvent event) {
        return toJson(event).getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Deserializes JSON string to event.
     */
    public static <T extends BaseEvent> T fromJson(String json, Class<T> eventClass) {
        try {
            return OBJECT_MAPPER.readValue(json, eventClass);
        } catch (JsonProcessingException e) {
            throw new EventSerializationException("Failed to deserialize event", e);
        }
    }

    /**
     * Deserializes JSON bytes to event.
     */
    public static <T extends BaseEvent> T fromBytes(byte[] bytes, Class<T> eventClass) {
        try {
            return OBJECT_MAPPER.readValue(bytes, eventClass);
        } catch (IOException e) {
            throw new EventSerializationException("Failed to deserialize event", e);
        }
    }

    public static class EventSerializationException extends RuntimeException {
        public EventSerializationException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}

