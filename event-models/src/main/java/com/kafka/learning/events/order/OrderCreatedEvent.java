package com.kafka.learning.events.order;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.kafka.learning.events.BaseEvent;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.EqualsAndHashCode;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/**
 * Event published when a new order is created.
 */
@Data
@SuperBuilder
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
public class OrderCreatedEvent extends BaseEvent {

    @NotNull
    @JsonProperty("order_id")
    private UUID orderId;

    @NotBlank
    @JsonProperty("customer_id")
    private String customerId;

    @NotNull
    @Positive
    @JsonProperty("total_amount")
    private BigDecimal totalAmount;

    @JsonProperty("currency")
    private String currency;

    @JsonProperty("items")
    private List<OrderItem> items;

    @JsonProperty("shipping_address")
    private Address shippingAddress;

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderItem {
        @JsonProperty("product_id")
        private String productId;

        @JsonProperty("product_name")
        private String productName;

        @JsonProperty("quantity")
        private int quantity;

        @JsonProperty("unit_price")
        private BigDecimal unitPrice;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Address {
        private String street;
        private String city;
        private String country;
        @JsonProperty("postal_code")
        private String postalCode;
    }
}

