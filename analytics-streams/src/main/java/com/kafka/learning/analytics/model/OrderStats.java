package com.kafka.learning.analytics.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Aggregated order statistics.
 * This will be computed by Kafka Streams.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderStats {

    private String windowKey;  // e.g., "2024-01-15T10:00:00Z"
    private long orderCount;
    private BigDecimal totalRevenue;
    private BigDecimal averageOrderValue;
    private long itemCount;
    private Instant windowStart;
    private Instant windowEnd;
    private Instant lastUpdated;

    /**
     * Create initial stats from first order.
     */
    public static OrderStats initial(BigDecimal amount, int items, Instant windowStart, Instant windowEnd) {
        return OrderStats.builder()
                .orderCount(1)
                .totalRevenue(amount)
                .averageOrderValue(amount)
                .itemCount(items)
                .windowStart(windowStart)
                .windowEnd(windowEnd)
                .lastUpdated(Instant.now())
                .build();
    }

    /**
     * Merge another order into stats.
     */
    public OrderStats merge(BigDecimal amount, int items) {
        this.orderCount++;
        this.totalRevenue = this.totalRevenue.add(amount);
        this.itemCount += items;
        this.averageOrderValue = this.totalRevenue.divide(
                BigDecimal.valueOf(orderCount), 2, java.math.RoundingMode.HALF_UP);
        this.lastUpdated = Instant.now();
        return this;
    }
}

