package com.ecommerce.integration.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class Product {

    @JsonProperty("product_id")
    private String productId;

    private String name;
    private String description;
    private String category;

    @JsonProperty("stock_level")
    private Integer stockLevel;

    private BigDecimal price;

    @JsonProperty("updated_at")
    private Instant updatedAt;

    private String checksum;

    private String vendor;
    private Boolean active;
}
