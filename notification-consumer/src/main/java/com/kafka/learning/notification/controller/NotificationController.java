package com.kafka.learning.notification.controller;

import com.kafka.learning.events.notification.NotificationEvent;
import com.kafka.learning.notification.service.NotificationService;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

/**
 * REST controller for testing notification sending.
 * In production, notifications would be triggered by Kafka consumers.
 */
@RestController
@RequestMapping("/api/v1/notifications")
@RequiredArgsConstructor
@Slf4j
public class NotificationController {

    private final NotificationService notificationService;

    /**
     * Test endpoint to manually trigger a notification.
     * Useful for testing before Kafka integration.
     */
    @PostMapping("/test")
    public ResponseEntity<String> testNotification(@Valid @RequestBody NotificationEvent event) {
        log.info("Received test notification request: {}", event.getNotificationType());
        notificationService.processNotification(event);
        return ResponseEntity.ok("Notification sent successfully");
    }

    /**
     * Get consumer status (will be useful after Kafka integration).
     */
    @GetMapping("/status")
    public ResponseEntity<ConsumerStatus> getStatus() {
        // TODO: Return actual Kafka consumer status after integration
        return ResponseEntity.ok(new ConsumerStatus(
                "notification-consumer",
                "NOT_STARTED",
                0,
                0
        ));
    }

    public record ConsumerStatus(
            String groupId,
            String status,
            long messagesProcessed,
            long messagesFailed
    ) {}
}

