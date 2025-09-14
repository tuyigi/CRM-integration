package com.ecommerce.integration.service;

import com.ecommerce.integration.config.IntegrationConfig;
import com.ecommerce.integration.model.Product;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

@Slf4j
@Service
@RequiredArgsConstructor
public class InventoryProducerService {

    private final RestTemplate restTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final IntegrationConfig config;
    private final CacheService cacheService;

    @Scheduled(cron = "0/30 * * * * *")
    public void fetchAndPublishInventory() {
        log.info("Starting inventory data fetch and publish cycle");
        Instant startTime = Instant.now();
        try {
            List<Product> products = fetchProductsFromInventory();
            int batchSize = config.getInventory().getBatchSize();
            List<CompletableFuture<Void>> futures = products.stream()
                    .collect(Collectors.groupingBy(p -> products.indexOf(p) / batchSize))
                    .values()
                    .stream()
                    .map(this::publishProductBatch)
                    .collect(Collectors.toList());

            CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
            long duration = Instant.now().toEpochMilli() - startTime.toEpochMilli();
            log.info("Successfully published {} inventory records in {}ms", products.size(), duration);

            if (duration > 300000) {
                log.warn("Inventory export took {}ms, exceeding 5minutes target", duration);
            }

        } catch (Exception e) {
            log.error("Failed to fetch and publish inventory data", e);
        }
    }

    @Retryable(
            value = {RestClientException.class},
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000, multiplier = 2)
    )
    public List<Product> fetchProductsFromInventory() {
        String cacheKey = "inventory_" + Instant.now().getEpochSecond() / 600;

        List<Product> cachedProducts = cacheService.getProducts(cacheKey);
        if (cachedProducts != null) {
            log.debug("Returning cached inventory data");
            return cachedProducts;
        }

        log.debug("Fetching products from Inventory API: {}", config.getInventory().getBaseUrl());

        Product[] products = restTemplate.getForObject(
                config.getInventory().getBaseUrl() + "/products",
                Product[].class
        );

        List<Product> productList = products != null ? Arrays.asList(products) : List.of();
        cacheService.putProducts(cacheKey, productList);

        return productList;
    }

    private CompletableFuture<Void> publishProductBatch(List<Product> products) {
        return CompletableFuture.runAsync(() -> {
            for (Product product : products) {
                publishProductData(product);
            }
        });
    }

    private void publishProductData(Product product) {
        try {
            product.setUpdatedAt(Instant.now());
            product.setChecksum(generateChecksum(product));

            String productJson = objectMapper.writeValueAsString(product);

            kafkaTemplate.send(config.getKafka().getTopics().getInventoryData(),
                    product.getProductId(), productJson);

            log.debug("Published inventory data for product ID: {}", product.getProductId());

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize product data for ID: {}", product.getProductId(), e);
        } catch (Exception e) {
            log.error("Failed to publish product data for ID: {}", product.getProductId(), e);
        }
    }

    private String generateChecksum(Product product) {
        return Integer.toHexString(
                (product.getProductId() + product.getName() + product.getStockLevel()).hashCode()
        );
    }
}

