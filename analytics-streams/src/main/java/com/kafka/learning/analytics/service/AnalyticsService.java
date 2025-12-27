package com.kafka.learning.analytics.service;

import com.kafka.learning.analytics.model.CustomerStats;
import com.kafka.learning.analytics.model.OrderStats;
import com.kafka.learning.analytics.model.TopProducts;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Service for analytics queries.
 * After Kafka Streams integration, this will query state stores.
 */
@Service
@Slf4j
public class AnalyticsService {

    // In-memory storage (will be replaced by Kafka Streams state stores)
    private final Map<String, OrderStats> hourlyStats = new ConcurrentHashMap<>();
    private final Map<String, CustomerStats> customerStats = new ConcurrentHashMap<>();
    private TopProducts topProducts = TopProducts.builder().maxSize(10).build();

    /**
     * Get order statistics for a specific time window.
     * TODO: Query Kafka Streams windowed state store.
     */
    public Mono<OrderStats> getOrderStatsForWindow(Instant windowStart, Duration windowSize) {
        log.debug("Getting order stats for window: {} - {}", 
                windowStart, windowStart.plus(windowSize));
        
        // TODO: Replace with Kafka Streams state store query
        // ReadOnlyWindowStore<String, OrderStats> store = 
        //     streams.store(StoreQueryParameters.fromNameAndType("order-stats", 
        //         QueryableStoreTypes.windowStore()));
        // return store.fetch("all", windowStart, windowStart.plus(windowSize));
        
        String windowKey = windowStart.toString();
        return Mono.justOrEmpty(hourlyStats.get(windowKey))
                .defaultIfEmpty(OrderStats.builder()
                        .windowStart(windowStart)
                        .windowEnd(windowStart.plus(windowSize))
                        .orderCount(0)
                        .totalRevenue(BigDecimal.ZERO)
                        .build());
    }

    /**
     * Get real-time order statistics stream.
     * TODO: Implement with Kafka Streams interactive queries.
     */
    public Flux<OrderStats> getOrderStatsStream() {
        log.debug("Starting order stats stream");
        
        // TODO: Replace with reactive stream from Kafka Streams
        return Flux.interval(Duration.ofSeconds(1))
                .map(tick -> OrderStats.builder()
                        .orderCount(0)
                        .totalRevenue(BigDecimal.ZERO)
                        .lastUpdated(Instant.now())
                        .build());
    }

    /**
     * Get statistics for a specific customer.
     * TODO: Query Kafka Streams KTable state store.
     */
    public Mono<CustomerStats> getCustomerStats(String customerId) {
        log.debug("Getting stats for customer: {}", customerId);
        
        // TODO: Replace with Kafka Streams state store query
        // ReadOnlyKeyValueStore<String, CustomerStats> store = 
        //     streams.store(StoreQueryParameters.fromNameAndType("customer-stats",
        //         QueryableStoreTypes.keyValueStore()));
        // return store.get(customerId);
        
        return Mono.justOrEmpty(customerStats.get(customerId));
    }

    /**
     * Get top products by quantity sold.
     * TODO: Query Kafka Streams aggregated state.
     */
    public Mono<TopProducts> getTopProducts(int limit) {
        log.debug("Getting top {} products", limit);
        
        // TODO: Replace with Kafka Streams state store query
        return Mono.just(topProducts);
    }

    /**
     * Get all customer statistics (paginated).
     */
    public Flux<CustomerStats> getAllCustomerStats(int page, int size) {
        return Flux.fromIterable(customerStats.values())
                .skip((long) page * size)
                .take(size);
    }

    // Temporary methods for in-memory updates (will be removed after Kafka Streams integration)

    public void updateOrderStats(String windowKey, OrderStats stats) {
        hourlyStats.put(windowKey, stats);
    }

    public void updateCustomerStats(String customerId, CustomerStats stats) {
        customerStats.put(customerId, stats);
    }

    public void updateTopProducts(TopProducts products) {
        this.topProducts = products;
    }
}

