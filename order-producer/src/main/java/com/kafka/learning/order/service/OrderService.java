package com.kafka.learning.order.service;

import com.kafka.learning.order.dto.CreateOrderRequest;
import com.kafka.learning.order.dto.OrderItemDto;
import com.kafka.learning.order.dto.OrderResponse;
import com.kafka.learning.order.dto.ShippingAddressDto;
import com.kafka.learning.order.entity.Order;
import com.kafka.learning.order.entity.OrderItem;
import com.kafka.learning.order.entity.ShippingAddress;
import com.kafka.learning.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    // TODO: Inject OutboxService for Kafka event publishing

    @Transactional
    public OrderResponse createOrder(CreateOrderRequest request) {
        log.info("Creating order for customer: {}", request.getCustomerId());

        Order order = Order.builder()
                .customerId(request.getCustomerId())
                .currency(request.getCurrency())
                .shippingAddress(mapToShippingAddress(request.getShippingAddress()))
                .build();

        // Add items and calculate total
        BigDecimal totalAmount = BigDecimal.ZERO;
        for (OrderItemDto itemDto : request.getItems()) {
            OrderItem item = OrderItem.builder()
                    .productId(itemDto.getProductId())
                    .productName(itemDto.getProductName())
                    .quantity(itemDto.getQuantity())
                    .unitPrice(itemDto.getUnitPrice())
                    .build();
            order.addItem(item);
            totalAmount = totalAmount.add(item.getSubtotal());
        }
        order.setTotalAmount(totalAmount);

        Order savedOrder = orderRepository.save(order);
        log.info("Order created with ID: {}", savedOrder.getId());

        // TODO: Create outbox event for Kafka publishing
        // outboxService.createEvent("Order", savedOrder.getId().toString(),
        //     "OrderCreated", "orders", orderCreatedEventPayload);

        return mapToResponse(savedOrder);
    }

    @Transactional
    public OrderResponse updateOrderStatus(UUID orderId, Order.OrderStatus newStatus) {
        log.info("Updating order {} status to {}", orderId, newStatus);

        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException("Order not found: " + orderId));

        Order.OrderStatus previousStatus = order.getStatus();
        order.setStatus(newStatus);

        Order updatedOrder = orderRepository.save(order);

        // TODO: Create outbox event for status change
        // outboxService.createEvent("Order", orderId.toString(),
        //     "OrderStatusChanged", "order-status", statusChangedEventPayload);

        log.info("Order {} status changed from {} to {}", orderId, previousStatus, newStatus);
        return mapToResponse(updatedOrder);
    }

    @Transactional(readOnly = true)
    public OrderResponse getOrder(UUID orderId) {
        Order order = orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException("Order not found: " + orderId));
        return mapToResponse(order);
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> getOrdersByCustomer(String customerId) {
        return orderRepository.findByCustomerId(customerId)
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    @Transactional(readOnly = true)
    public List<OrderResponse> getAllOrders() {
        return orderRepository.findAll()
                .stream()
                .map(this::mapToResponse)
                .collect(Collectors.toList());
    }

    private OrderResponse mapToResponse(Order order) {
        return OrderResponse.builder()
                .id(order.getId())
                .customerId(order.getCustomerId())
                .totalAmount(order.getTotalAmount())
                .currency(order.getCurrency())
                .status(order.getStatus())
                .items(order.getItems().stream()
                        .map(this::mapToItemDto)
                        .collect(Collectors.toList()))
                .shippingAddress(mapToAddressDto(order.getShippingAddress()))
                .createdAt(order.getCreatedAt())
                .updatedAt(order.getUpdatedAt())
                .build();
    }

    private OrderItemDto mapToItemDto(OrderItem item) {
        return OrderItemDto.builder()
                .productId(item.getProductId())
                .productName(item.getProductName())
                .quantity(item.getQuantity())
                .unitPrice(item.getUnitPrice())
                .build();
    }

    private ShippingAddress mapToShippingAddress(ShippingAddressDto dto) {
        if (dto == null) return null;
        return ShippingAddress.builder()
                .street(dto.getStreet())
                .city(dto.getCity())
                .country(dto.getCountry())
                .postalCode(dto.getPostalCode())
                .build();
    }

    private ShippingAddressDto mapToAddressDto(ShippingAddress address) {
        if (address == null) return null;
        return ShippingAddressDto.builder()
                .street(address.getStreet())
                .city(address.getCity())
                .country(address.getCountry())
                .postalCode(address.getPostalCode())
                .build();
    }

    public static class OrderNotFoundException extends RuntimeException {
        public OrderNotFoundException(String message) {
            super(message);
        }
    }
}

