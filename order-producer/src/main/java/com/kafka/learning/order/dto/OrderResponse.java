package com.kafka.learning.order.dto;

import com.kafka.learning.order.entity.Order;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderResponse {

    private UUID id;
    private String customerId;
    private BigDecimal totalAmount;
    private String currency;
    private Order.OrderStatus status;
    private List<OrderItemDto> items;
    private ShippingAddressDto shippingAddress;
    private Instant createdAt;
    private Instant updatedAt;
}

