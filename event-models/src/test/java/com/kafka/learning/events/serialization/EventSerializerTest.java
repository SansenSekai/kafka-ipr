package com.kafka.learning.events.serialization;

import com.kafka.learning.events.order.OrderCreatedEvent;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class EventSerializerTest {

    @Test
    void shouldSerializeAndDeserializeOrderCreatedEvent() {
        // Given
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("OrderCreated")
                .createdAt(Instant.now())
                .schemaVersion(1)
                .correlationId(UUID.randomUUID())
                .source("order-producer")
                .orderId(UUID.randomUUID())
                .customerId("customer-123")
                .totalAmount(new BigDecimal("99.99"))
                .currency("RUB")
                .items(List.of(
                        new OrderCreatedEvent.OrderItem(
                                "prod-1", "Product 1", 2, new BigDecimal("49.99")
                        )
                ))
                .shippingAddress(new OrderCreatedEvent.Address(
                        "Main Street 1", "Moscow", "Russia", "123456"
                ))
                .build();

        // When
        String json = EventSerializer.toJson(event);
        OrderCreatedEvent deserialized = EventSerializer.fromJson(json, OrderCreatedEvent.class);

        // Then
        assertNotNull(json);
        assertNotNull(deserialized);
        assertEquals(event.getEventId(), deserialized.getEventId());
        assertEquals(event.getOrderId(), deserialized.getOrderId());
        assertEquals(event.getCustomerId(), deserialized.getCustomerId());
        assertEquals(0, event.getTotalAmount().compareTo(deserialized.getTotalAmount()));
        assertEquals(event.getCurrency(), deserialized.getCurrency());
        assertEquals(1, deserialized.getItems().size());
        assertNotNull(deserialized.getShippingAddress());
    }

    @Test
    void shouldHandleNullFields() {
        // Given
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("OrderCreated")
                .createdAt(Instant.now())
                .orderId(UUID.randomUUID())
                .customerId("customer-123")
                .totalAmount(new BigDecimal("50.00"))
                .build();

        // When
        String json = EventSerializer.toJson(event);
        OrderCreatedEvent deserialized = EventSerializer.fromJson(json, OrderCreatedEvent.class);

        // Then
        assertNotNull(deserialized);
        assertNull(deserialized.getItems());
        assertNull(deserialized.getShippingAddress());
    }

    @Test
    void shouldSerializeToBytes() {
        // Given
        OrderCreatedEvent event = OrderCreatedEvent.builder()
                .eventId(UUID.randomUUID())
                .eventType("OrderCreated")
                .createdAt(Instant.now())
                .orderId(UUID.randomUUID())
                .customerId("customer-123")
                .totalAmount(new BigDecimal("100.00"))
                .build();

        // When
        byte[] bytes = EventSerializer.toBytes(event);
        OrderCreatedEvent deserialized = EventSerializer.fromBytes(bytes, OrderCreatedEvent.class);

        // Then
        assertNotNull(bytes);
        assertTrue(bytes.length > 0);
        assertNotNull(deserialized);
        assertEquals(event.getEventId(), deserialized.getEventId());
    }
}

