package com.kafka.learning.analytics.controller;

import com.kafka.learning.analytics.model.CustomerStats;
import com.kafka.learning.analytics.model.OrderStats;
import com.kafka.learning.analytics.model.TopProducts;
import com.kafka.learning.analytics.service.AnalyticsService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;

/**
 * Reactive REST controller for analytics queries.
 * Uses WebFlux for non-blocking operations.
 */
@RestController
@RequestMapping("/api/v1/analytics")
@RequiredArgsConstructor
@Slf4j
public class AnalyticsController {

    private final AnalyticsService analyticsService;

    /**
     * Get order statistics for a specific hour.
     */
    @GetMapping("/orders/hourly")
    public Mono<OrderStats> getHourlyStats(
            @RequestParam(required = false) Instant windowStart) {
        
        Instant start = windowStart != null ? windowStart : 
                Instant.now().truncatedTo(java.time.temporal.ChronoUnit.HOURS);
        
        return analyticsService.getOrderStatsForWindow(start, Duration.ofHours(1));
    }

    /**
     * Stream real-time order statistics (Server-Sent Events).
     */
    @GetMapping(value = "/orders/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<OrderStats> streamOrderStats() {
        log.info("Client connected to order stats stream");
        return analyticsService.getOrderStatsStream();
    }

    /**
     * Get statistics for a specific customer.
     */
    @GetMapping("/customers/{customerId}")
    public Mono<CustomerStats> getCustomerStats(@PathVariable String customerId) {
        return analyticsService.getCustomerStats(customerId)
                .switchIfEmpty(Mono.error(new CustomerNotFoundException(customerId)));
    }

    /**
     * Get all customer statistics (paginated).
     */
    @GetMapping("/customers")
    public Flux<CustomerStats> getAllCustomerStats(
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(defaultValue = "20") int size) {
        return analyticsService.getAllCustomerStats(page, size);
    }

    /**
     * Get top products by quantity sold.
     */
    @GetMapping("/products/top")
    public Mono<TopProducts> getTopProducts(
            @RequestParam(defaultValue = "10") int limit) {
        return analyticsService.getTopProducts(limit);
    }

    /**
     * Health check for Kafka Streams.
     */
    @GetMapping("/health")
    public Mono<StreamsHealth> getStreamsHealth() {
        // TODO: Return actual Kafka Streams state after integration
        return Mono.just(new StreamsHealth(
                "NOT_STARTED",
                0,
                0,
                null
        ));
    }

    public record StreamsHealth(
            String state,
            long processedRecords,
            long stateStoreSize,
            String lastError
    ) {}

    public static class CustomerNotFoundException extends RuntimeException {
        public CustomerNotFoundException(String customerId) {
            super("Customer not found: " + customerId);
        }
    }

    @ExceptionHandler(CustomerNotFoundException.class)
    public Mono<CustomerStats> handleNotFound(CustomerNotFoundException ex) {
        return Mono.empty();
    }
}

