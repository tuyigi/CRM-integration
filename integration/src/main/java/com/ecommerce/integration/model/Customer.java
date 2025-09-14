package com.ecommerce.integration.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.Data;

import java.time.Instant;

@Data
@JsonIgnoreProperties(ignoreUnknown = true)
public class Customer {

    private String id;
    private String name;
    private String email;
    private String phone;
    private String address;

    @JsonProperty("created_at")
    private Instant createdAt;

    @JsonProperty("processed_at")
    private Instant processedAt;

    private String checksum;

    private String segment;
    private String status;
}
