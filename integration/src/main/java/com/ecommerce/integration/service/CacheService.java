package com.ecommerce.integration.service;

import com.ecommerce.integration.model.Customer;
import com.ecommerce.integration.model.Product;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class CacheService {

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public List<Customer> getCustomers(String key) {
        try {
            String cached = redisTemplate.opsForValue().get("customers:" + key);
            if (cached != null) {
                return objectMapper.readValue(cached, new TypeReference<List<Customer>>() {});
            }
        } catch (Exception e) {
            log.warn("Failed to read customers from cache", e);
        }
        return null;
    }

    public void putCustomers(String key, List<Customer> customers) {
        try {
            String json = objectMapper.writeValueAsString(customers);
            redisTemplate.opsForValue().set("customers:" + key, json, Duration.ofMinutes(10));
        } catch (Exception e) {
            log.warn("Failed to cache customers", e);
        }
    }

    public List<Product> getProducts(String key) {
        try {
            String cached = redisTemplate.opsForValue().get("products:" + key);
            if (cached != null) {
                return objectMapper.readValue(cached, new TypeReference<List<Product>>() {});
            }
        } catch (Exception e) {
            log.warn("Failed to read products from cache", e);
        }
        return null;
    }

    public void putProducts(String key, List<Product> products) {
        try {
            String json = objectMapper.writeValueAsString(products);
            redisTemplate.opsForValue().set("products:" + key, json, Duration.ofMinutes(15));
        } catch (Exception e) {
            log.warn("Failed to cache products", e);
        }
    }
}
