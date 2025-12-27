package com.kafka.learning.order.repository;

import com.kafka.learning.order.entity.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    /**
     * Find pending events ordered by creation time (FIFO).
     */
    List<OutboxEvent> findByStatusOrderByCreatedAtAsc(OutboxEvent.OutboxStatus status);

    /**
     * Find pending events with limit for batch processing.
     */
    @Query("SELECT e FROM OutboxEvent e WHERE e.status = :status ORDER BY e.createdAt ASC LIMIT :limit")
    List<OutboxEvent> findPendingEvents(OutboxEvent.OutboxStatus status, int limit);

    /**
     * Find failed events that should be retried.
     */
    @Query("SELECT e FROM OutboxEvent e WHERE e.status = 'FAILED' AND e.retryCount < :maxRetries ORDER BY e.createdAt ASC")
    List<OutboxEvent> findRetryableEvents(int maxRetries);

    /**
     * Delete old published events for cleanup.
     */
    @Modifying
    @Query("DELETE FROM OutboxEvent e WHERE e.status = 'PUBLISHED' AND e.publishedAt < :before")
    int deletePublishedEventsBefore(Instant before);

    /**
     * Count events by status for monitoring.
     */
    long countByStatus(OutboxEvent.OutboxStatus status);
}

