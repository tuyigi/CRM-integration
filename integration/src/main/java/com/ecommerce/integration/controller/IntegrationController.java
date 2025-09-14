package com.ecommerce.integration.controller;

import com.ecommerce.integration.service.CustomerProducerService;
import com.ecommerce.integration.service.InventoryProducerService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class IntegrationController {

    private final CustomerProducerService customerProducerService;
    private final InventoryProducerService inventoryProducerService;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> health() {
        Map<String, Object> health = new HashMap<>();
        health.put("status", "UP");
        health.put("timestamp", System.currentTimeMillis());
        health.put("kafka", checkKafkaHealth());
        return ResponseEntity.ok(health);
    }

    @PostMapping("/trigger/customers")
    public ResponseEntity<Map<String, String>> triggerCustomerFetch() {
        try {
            customerProducerService.fetchAndPublishCustomers();
            return ResponseEntity.ok(Map.of("status", "triggered", "type", "customers"));
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    @PostMapping("/trigger/inventory")
    public ResponseEntity<Map<String, String>> triggerInventoryFetch() {
        try {
            inventoryProducerService.fetchAndPublishInventory();
            return ResponseEntity.ok(Map.of("status", "triggered", "type", "inventory"));
        } catch (Exception e) {
            return ResponseEntity.internalServerError()
                    .body(Map.of("status", "error", "message", e.getMessage()));
        }
    }

    private String checkKafkaHealth() {
        try {
            kafkaTemplate.partitionsFor("customer_data");
            return "UP";
        } catch (Exception e) {
            return "DOWN";
        }
    }
}