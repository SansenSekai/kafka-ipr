package com.kafka.learning.audit.repository;

import com.kafka.learning.audit.entity.AuditLog;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public interface AuditLogRepository extends JpaRepository<AuditLog, Long> {

    /**
     * Check if event was already processed (idempotency check).
     */
    boolean existsByEventId(UUID eventId);

    /**
     * Find audit log by event ID.
     */
    Optional<AuditLog> findByEventId(UUID eventId);

    /**
     * Find logs by actor.
     */
    Page<AuditLog> findByActorIdOrderByCreatedAtDesc(String actorId, Pageable pageable);

    /**
     * Find logs by resource.
     */
    Page<AuditLog> findByResourceTypeAndResourceIdOrderByCreatedAtDesc(
            String resourceType, String resourceId, Pageable pageable);

    /**
     * Find logs by action type.
     */
    Page<AuditLog> findByActionTypeOrderByCreatedAtDesc(
            AuditLog.ActionType actionType, Pageable pageable);

    /**
     * Find logs within time range.
     */
    @Query("SELECT a FROM AuditLog a WHERE a.eventTimestamp BETWEEN :start AND :end ORDER BY a.eventTimestamp DESC")
    Page<AuditLog> findByTimeRange(Instant start, Instant end, Pageable pageable);

    /**
     * Find failed actions.
     */
    Page<AuditLog> findByActionResultOrderByCreatedAtDesc(
            AuditLog.ActionResult result, Pageable pageable);

    /**
     * Count by action type for statistics.
     */
    @Query("SELECT a.actionType, COUNT(a) FROM AuditLog a WHERE a.eventTimestamp >= :since GROUP BY a.actionType")
    List<Object[]> countByActionTypeSince(Instant since);

    /**
     * Find recent logs by correlation ID for tracing.
     */
    List<AuditLog> findByCorrelationIdOrderByEventTimestamp(UUID correlationId);
}

