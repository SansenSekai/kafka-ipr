package com.kafka.learning.events.payment;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.kafka.learning.events.BaseEvent;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Event published when a payment is processed.
 */
@Data
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class PaymentProcessedEvent extends BaseEvent {

    @NotNull
    @JsonProperty("payment_id")
    private UUID paymentId;

    @NotNull
    @JsonProperty("order_id")
    private UUID orderId;

    @JsonProperty("customer_id")
    private String customerId;

    @NotNull
    @Positive
    @JsonProperty("amount")
    private BigDecimal amount;

    @JsonProperty("currency")
    private String currency;

    @NotNull
    @JsonProperty("status")
    private PaymentStatus status;

    @JsonProperty("payment_method")
    private PaymentMethod paymentMethod;

    @JsonProperty("transaction_id")
    private String transactionId;

    @JsonProperty("failure_reason")
    private String failureReason;

    public enum PaymentStatus {
        PENDING,
        AUTHORIZED,
        CAPTURED,
        FAILED,
        REFUNDED,
        CANCELLED
    }

    public enum PaymentMethod {
        CREDIT_CARD,
        DEBIT_CARD,
        BANK_TRANSFER,
        DIGITAL_WALLET,
        CRYPTO
    }
}

