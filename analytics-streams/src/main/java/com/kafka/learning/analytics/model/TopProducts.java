package com.kafka.learning.analytics.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Top N products by quantity sold.
 * Computed using Kafka Streams aggregation.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TopProducts {

    @Builder.Default
    private List<ProductStat> products = new ArrayList<>();
    private int maxSize;
    private Instant lastUpdated;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ProductStat {
        private String productId;
        private String productName;
        private long quantitySold;
        private BigDecimal totalRevenue;
    }

    /**
     * Add or update a product in the top list.
     */
    public TopProducts addProduct(String productId, String productName, int quantity, BigDecimal revenue) {
        ProductStat existing = products.stream()
                .filter(p -> p.getProductId().equals(productId))
                .findFirst()
                .orElse(null);

        if (existing != null) {
            existing.setQuantitySold(existing.getQuantitySold() + quantity);
            existing.setTotalRevenue(existing.getTotalRevenue().add(revenue));
        } else {
            products.add(ProductStat.builder()
                    .productId(productId)
                    .productName(productName)
                    .quantitySold(quantity)
                    .totalRevenue(revenue)
                    .build());
        }

        // Sort and keep top N
        products.sort(Comparator.comparingLong(ProductStat::getQuantitySold).reversed());
        if (products.size() > maxSize) {
            products = new ArrayList<>(products.subList(0, maxSize));
        }

        this.lastUpdated = Instant.now();
        return this;
    }
}

