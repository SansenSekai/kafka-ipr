package com.kafka.learning.audit.entity;

import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

/**
 * Tracks processed Kafka offsets in database.
 * Used for exactly-once semantics by storing offsets in the same transaction as data.
 */
@Entity
@Table(name = "processed_offsets", uniqueConstraints = {
    @UniqueConstraint(columnNames = {"consumer_group", "topic", "partition_id"})
})
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ProcessedOffset {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    /**
     * Consumer group ID.
     */
    @Column(name = "consumer_group", nullable = false)
    private String consumerGroup;

    /**
     * Kafka topic name.
     */
    @Column(name = "topic", nullable = false)
    private String topic;

    /**
     * Partition ID.
     */
    @Column(name = "partition_id", nullable = false)
    private int partitionId;

    /**
     * Last successfully processed offset.
     */
    @Column(name = "last_offset", nullable = false)
    private long lastOffset;

    /**
     * Timestamp of last update.
     */
    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @PrePersist
    @PreUpdate
    protected void onUpdate() {
        updatedAt = Instant.now();
    }
}

