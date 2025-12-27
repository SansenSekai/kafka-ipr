package com.kafka.learning.analytics.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Per-customer aggregated statistics.
 * This will be computed by Kafka Streams KTable.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CustomerStats {

    private String customerId;
    private long orderCount;
    private BigDecimal totalSpent;
    private BigDecimal averageOrderValue;
    private Instant firstOrderAt;
    private Instant lastOrderAt;
    private String lastOrderId;

    /**
     * Create initial stats from first order.
     */
    public static CustomerStats initial(String customerId, String orderId, BigDecimal amount) {
        Instant now = Instant.now();
        return CustomerStats.builder()
                .customerId(customerId)
                .orderCount(1)
                .totalSpent(amount)
                .averageOrderValue(amount)
                .firstOrderAt(now)
                .lastOrderAt(now)
                .lastOrderId(orderId)
                .build();
    }

    /**
     * Merge another order into stats.
     */
    public CustomerStats merge(String orderId, BigDecimal amount) {
        this.orderCount++;
        this.totalSpent = this.totalSpent.add(amount);
        this.averageOrderValue = this.totalSpent.divide(
                BigDecimal.valueOf(orderCount), 2, java.math.RoundingMode.HALF_UP);
        this.lastOrderAt = Instant.now();
        this.lastOrderId = orderId;
        return this;
    }
}

