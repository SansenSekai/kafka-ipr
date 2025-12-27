package com.kafka.learning.events;

import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.time.Instant;
import java.util.UUID;

/**
 * Base class for all domain events.
 * Contains common metadata fields required for event processing.
 */
@Data
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
public abstract class BaseEvent {

    /**
     * Unique identifier for the event instance.
     * Used for idempotency checks and deduplication.
     */
    @JsonProperty("event_id")
    private UUID eventId;

    /**
     * Type/name of the event (e.g., "OrderCreated", "PaymentProcessed").
     */
    @JsonProperty("event_type")
    private String eventType;

    /**
     * Timestamp when the event was created.
     */
    @JsonProperty("created_at")
    private Instant createdAt;

    /**
     * Version of the event schema for evolution support.
     */
    @JsonProperty("schema_version")
    private int schemaVersion;

    /**
     * Correlation ID for tracing events across services.
     */
    @JsonProperty("correlation_id")
    private UUID correlationId;

    /**
     * Source service/module that produced the event.
     */
    @JsonProperty("source")
    private String source;
}

