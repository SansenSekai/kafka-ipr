package com.kafka.learning.events.order;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.kafka.learning.events.BaseEvent;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.util.UUID;

/**
 * Event published when an order's status changes.
 */
@Data
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class OrderStatusChangedEvent extends BaseEvent {

    @NotNull
    @JsonProperty("order_id")
    private UUID orderId;

    @JsonProperty("previous_status")
    private OrderStatus previousStatus;

    @NotNull
    @JsonProperty("new_status")
    private OrderStatus newStatus;

    @JsonProperty("reason")
    private String reason;

    public enum OrderStatus {
        PENDING,
        CONFIRMED,
        PROCESSING,
        SHIPPED,
        DELIVERED,
        CANCELLED,
        REFUNDED
    }
}

