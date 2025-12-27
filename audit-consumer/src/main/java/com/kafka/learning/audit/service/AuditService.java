package com.kafka.learning.audit.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.kafka.learning.audit.entity.AuditLog;
import com.kafka.learning.audit.repository.AuditLogRepository;
import com.kafka.learning.events.audit.AuditEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Service for processing and storing audit events.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class AuditService {

    private final AuditLogRepository auditLogRepository;
    private final ObjectMapper objectMapper;

    /**
     * Process and store an audit event.
     * This method is called by Kafka consumer.
     */
    @Transactional
    public void processAuditEvent(AuditEvent event, String topic, int partition, long offset) {
        log.debug("Processing audit event: eventId={}, action={}", 
                event.getEventId(), event.getAction());

        // Idempotency check
        if (auditLogRepository.existsByEventId(event.getEventId())) {
            log.warn("Duplicate event detected, skipping: {}", event.getEventId());
            return;
        }

        AuditLog auditLog = mapToEntity(event, topic, partition, offset);
        auditLogRepository.save(auditLog);

        log.info("Audit event stored: eventId={}, action={}, actor={}", 
                event.getEventId(), event.getAction(), event.getActorId());
    }

    /**
     * Check if event was already processed.
     */
    public boolean isProcessed(UUID eventId) {
        return auditLogRepository.existsByEventId(eventId);
    }

    /**
     * Get audit logs for an actor.
     */
    @Transactional(readOnly = true)
    public Page<AuditLog> getLogsByActor(String actorId, Pageable pageable) {
        return auditLogRepository.findByActorIdOrderByCreatedAtDesc(actorId, pageable);
    }

    /**
     * Get audit logs for a resource.
     */
    @Transactional(readOnly = true)
    public Page<AuditLog> getLogsByResource(String resourceType, String resourceId, Pageable pageable) {
        return auditLogRepository.findByResourceTypeAndResourceIdOrderByCreatedAtDesc(
                resourceType, resourceId, pageable);
    }

    /**
     * Get audit logs within time range.
     */
    @Transactional(readOnly = true)
    public Page<AuditLog> getLogsByTimeRange(Instant start, Instant end, Pageable pageable) {
        return auditLogRepository.findByTimeRange(start, end, pageable);
    }

    /**
     * Get audit trail by correlation ID.
     */
    @Transactional(readOnly = true)
    public java.util.List<AuditLog> getAuditTrail(UUID correlationId) {
        return auditLogRepository.findByCorrelationIdOrderByEventTimestamp(correlationId);
    }

    private AuditLog mapToEntity(AuditEvent event, String topic, int partition, long offset) {
        return AuditLog.builder()
                .eventId(event.getEventId())
                .kafkaTopic(topic)
                .kafkaPartition(partition)
                .kafkaOffset(offset)
                .action(event.getAction())
                .actionType(mapActionType(event.getActionType()))
                .actionResult(mapActionResult(event.getResult()))
                .actorId(event.getActorId())
                .actorType(mapActorType(event.getActorType()))
                .resourceType(event.getResourceType())
                .resourceId(event.getResourceId())
                .oldValue(toJson(event.getOldValue()))
                .newValue(toJson(event.getNewValue()))
                .metadata(toJson(event.getMetadata()))
                .ipAddress(event.getIpAddress())
                .userAgent(event.getUserAgent())
                .correlationId(event.getCorrelationId())
                .sourceService(event.getSource())
                .errorMessage(event.getErrorMessage())
                .eventTimestamp(event.getCreatedAt())
                .build();
    }

    private AuditLog.ActionType mapActionType(AuditEvent.ActionType type) {
        if (type == null) return AuditLog.ActionType.READ;
        return AuditLog.ActionType.valueOf(type.name());
    }

    private AuditLog.ActorType mapActorType(AuditEvent.ActorType type) {
        if (type == null) return AuditLog.ActorType.SYSTEM;
        return AuditLog.ActorType.valueOf(type.name());
    }

    private AuditLog.ActionResult mapActionResult(AuditEvent.ActionResult result) {
        if (result == null) return AuditLog.ActionResult.SUCCESS;
        return AuditLog.ActionResult.valueOf(result.name());
    }

    private String toJson(Object obj) {
        if (obj == null) return null;
        try {
            return objectMapper.writeValueAsString(obj);
        } catch (JsonProcessingException e) {
            log.warn("Failed to serialize object to JSON", e);
            return obj.toString();
        }
    }
}

