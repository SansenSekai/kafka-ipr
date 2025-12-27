package com.kafka.learning.audit.controller;

import com.kafka.learning.audit.entity.AuditLog;
import com.kafka.learning.audit.service.AuditService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.web.PageableDefault;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * REST controller for querying audit logs.
 */
@RestController
@RequestMapping("/api/v1/audit")
@RequiredArgsConstructor
@Slf4j
public class AuditController {

    private final AuditService auditService;

    /**
     * Get audit logs for a specific actor (user/service).
     */
    @GetMapping("/actor/{actorId}")
    public ResponseEntity<Page<AuditLog>> getLogsByActor(
            @PathVariable String actorId,
            @PageableDefault(size = 20) Pageable pageable) {
        
        log.debug("Getting audit logs for actor: {}", actorId);
        return ResponseEntity.ok(auditService.getLogsByActor(actorId, pageable));
    }

    /**
     * Get audit logs for a specific resource.
     */
    @GetMapping("/resource/{resourceType}/{resourceId}")
    public ResponseEntity<Page<AuditLog>> getLogsByResource(
            @PathVariable String resourceType,
            @PathVariable String resourceId,
            @PageableDefault(size = 20) Pageable pageable) {
        
        log.debug("Getting audit logs for resource: {}/{}", resourceType, resourceId);
        return ResponseEntity.ok(auditService.getLogsByResource(resourceType, resourceId, pageable));
    }

    /**
     * Get audit logs within a time range.
     */
    @GetMapping("/time-range")
    public ResponseEntity<Page<AuditLog>> getLogsByTimeRange(
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant start,
            @RequestParam @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) Instant end,
            @PageableDefault(size = 20) Pageable pageable) {
        
        log.debug("Getting audit logs from {} to {}", start, end);
        return ResponseEntity.ok(auditService.getLogsByTimeRange(start, end, pageable));
    }

    /**
     * Get audit trail by correlation ID (for distributed tracing).
     */
    @GetMapping("/trace/{correlationId}")
    public ResponseEntity<List<AuditLog>> getAuditTrail(@PathVariable UUID correlationId) {
        log.debug("Getting audit trail for correlation: {}", correlationId);
        return ResponseEntity.ok(auditService.getAuditTrail(correlationId));
    }

    /**
     * Get consumer status.
     */
    @GetMapping("/status")
    public ResponseEntity<ConsumerStatus> getStatus() {
        // TODO: Return actual Kafka consumer status after integration
        return ResponseEntity.ok(new ConsumerStatus(
                "audit-consumer",
                "NOT_STARTED",
                0,
                0,
                null
        ));
    }

    public record ConsumerStatus(
            String groupId,
            String status,
            long messagesProcessed,
            long messagesFailed,
            String lastProcessedOffset
    ) {}
}

