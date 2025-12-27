package com.kafka.learning.order.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;

/**
 * Transactional Outbox pattern entity.
 * Events are stored in this table within the same transaction as the business operation,
 * then a separate process publishes them to Kafka.
 */
@Entity
@Table(name = "outbox_events", indexes = {
    @Index(name = "idx_outbox_status", columnList = "status"),
    @Index(name = "idx_outbox_created_at", columnList = "created_at")
})
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OutboxEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    /**
     * Aggregate type (e.g., "Order", "Payment")
     */
    @Column(name = "aggregate_type", nullable = false)
    private String aggregateType;

    /**
     * Aggregate ID for routing/partitioning
     */
    @Column(name = "aggregate_id", nullable = false)
    private String aggregateId;

    /**
     * Event type (e.g., "OrderCreated", "OrderStatusChanged")
     */
    @Column(name = "event_type", nullable = false)
    private String eventType;

    /**
     * Target Kafka topic
     */
    @Column(name = "topic", nullable = false)
    private String topic;

    /**
     * Serialized event payload (JSON)
     */
    @Column(name = "payload", nullable = false, columnDefinition = "CLOB")
    private String payload;

    /**
     * Current status of the outbox event
     */
    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    @Builder.Default
    private OutboxStatus status = OutboxStatus.PENDING;

    /**
     * Number of publish attempts
     */
    @Column(name = "retry_count")
    @Builder.Default
    private int retryCount = 0;

    /**
     * Last error message if publish failed
     */
    @Column(name = "last_error", columnDefinition = "CLOB")
    private String lastError;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "published_at")
    private Instant publishedAt;

    @PrePersist
    protected void onCreate() {
        createdAt = Instant.now();
    }

    public enum OutboxStatus {
        PENDING,
        PUBLISHED,
        FAILED
    }
}

