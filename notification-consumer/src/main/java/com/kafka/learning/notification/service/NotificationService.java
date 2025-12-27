package com.kafka.learning.notification.service;

import com.kafka.learning.events.notification.NotificationEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Service for processing and sending notifications.
 * TODO: Will be called by Kafka consumer after integration.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class NotificationService {

    private final EmailService emailService;
    private final SmsService smsService;
    private final PushNotificationService pushService;

    /**
     * Process a notification event and send via appropriate channel.
     * This method will be called by Kafka consumer.
     * 
     * @param event the notification event to process
     * @throws NotificationException if sending fails
     */
    public void processNotification(NotificationEvent event) {
        log.info("Processing notification: type={}, channel={}, recipient={}",
                event.getNotificationType(), event.getChannel(), event.getRecipientId());

        try {
            switch (event.getChannel()) {
                case EMAIL -> emailService.sendEmail(
                        event.getRecipientEmail(),
                        event.getTemplateId(),
                        event.getTemplateData()
                );
                case SMS -> smsService.sendSms(
                        event.getRecipientPhone(),
                        event.getTemplateId(),
                        event.getTemplateData()
                );
                case PUSH -> pushService.sendPush(
                        event.getRecipientId(),
                        event.getTemplateId(),
                        event.getTemplateData()
                );
                case IN_APP -> log.info("In-app notification stored for user: {}", event.getRecipientId());
            }

            log.info("Notification sent successfully: eventId={}", event.getEventId());
        } catch (Exception e) {
            log.error("Failed to send notification: eventId={}, error={}",
                    event.getEventId(), e.getMessage());
            throw new NotificationException("Failed to send notification", e);
        }
    }

    /**
     * Check if a notification was already processed (for idempotency).
     * TODO: Implement with Redis or database for deduplication.
     */
    public boolean isAlreadyProcessed(String eventId) {
        // TODO: Check in Redis/DB if this event was already processed
        return false;
    }

    /**
     * Mark notification as processed (for idempotency).
     */
    public void markAsProcessed(String eventId) {
        // TODO: Store in Redis/DB with TTL
        log.debug("Marked notification as processed: {}", eventId);
    }

    public static class NotificationException extends RuntimeException {
        public NotificationException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}

