package com.kafka.learning.events.notification;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.kafka.learning.events.BaseEvent;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.util.Map;

/**
 * Event representing a notification to be sent to a user.
 */
@Data
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class NotificationEvent extends BaseEvent {

    @NotBlank
    @JsonProperty("recipient_id")
    private String recipientId;

    @JsonProperty("recipient_email")
    private String recipientEmail;

    @JsonProperty("recipient_phone")
    private String recipientPhone;

    @NotNull
    @JsonProperty("notification_type")
    private NotificationType notificationType;

    @NotNull
    @JsonProperty("channel")
    private NotificationChannel channel;

    @NotBlank
    @JsonProperty("template_id")
    private String templateId;

    @JsonProperty("template_data")
    private Map<String, Object> templateData;

    @JsonProperty("priority")
    private Priority priority;

    public enum NotificationType {
        ORDER_CONFIRMATION,
        ORDER_SHIPPED,
        ORDER_DELIVERED,
        PAYMENT_RECEIVED,
        PAYMENT_FAILED,
        PROMOTIONAL,
        SYSTEM_ALERT
    }

    public enum NotificationChannel {
        EMAIL,
        SMS,
        PUSH,
        IN_APP
    }

    public enum Priority {
        LOW,
        NORMAL,
        HIGH,
        URGENT
    }
}

