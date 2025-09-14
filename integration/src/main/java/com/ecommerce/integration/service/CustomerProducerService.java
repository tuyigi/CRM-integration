package com.ecommerce.integration.service;

import com.ecommerce.integration.config.IntegrationConfig;
import com.ecommerce.integration.model.Customer;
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
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class CustomerProducerService {

    private final RestTemplate restTemplate;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final IntegrationConfig config;
    private final CacheService cacheService;

    @Scheduled(cron = "0/30 * * * * *")
    public void fetchAndPublishCustomers() {
        log.info("Starting customer data fetch and publish cycle");

        try {
            List<Customer> customers = fetchCustomersFromCRM();
            int publishedCount = 0;

            for (Customer customer : customers) {
                if (publishCustomerData(customer)) {
                    publishedCount++;
                }
            }

            log.info("Successfully published {} customer records", publishedCount);

        } catch (Exception e) {
            log.error("Failed to fetch and publish customer data", e);
        }
    }

    @Retryable(
            value = {RestClientException.class},
            maxAttempts = 3,
            backoff = @Backoff(delay = 1000, multiplier = 2)
    )
    public List<Customer> fetchCustomersFromCRM() {
        String cacheKey = "customers_" + Instant.now().getEpochSecond() / 300;
        log.debug("customer cache key: {}", cacheKey);
        List<Customer> cachedCustomers = cacheService.getCustomers(cacheKey);
        if (cachedCustomers != null) {
            log.debug("Returning cached customer data");
            return cachedCustomers;
        }

        log.debug("Fetching customers from CRM API: {}", config.getCrm().getBaseUrl());

        Customer[] customers = restTemplate.getForObject(
                config.getCrm().getBaseUrl() + "/customers",
                Customer[].class
        );

        List<Customer> customerList = customers != null ? Arrays.asList(customers) : List.of();
        cacheService.putCustomers(cacheKey, customerList);

        return customerList;
    }

    private boolean publishCustomerData(Customer customer) {
        try {
            customer.setProcessedAt(Instant.now());
            customer.setChecksum(generateChecksum(customer));

            String customerJson = objectMapper.writeValueAsString(customer);

            kafkaTemplate.send(config.getKafka().getTopics().getCustomerData(),
                    customer.getId(), customerJson);

            log.debug("Published customer data for ID: {}", customer.getId());
            return true;

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize customer data for ID: {}", customer.getId(), e);
            return false;
        } catch (Exception e) {
            log.error("Failed to publish customer data for ID: {}", customer.getId(), e);
            return false;
        }
    }

    private String generateChecksum(Customer customer) {
        return Integer.toHexString(
                (customer.getId() + customer.getName() + customer.getEmail()).hashCode()
        );
    }
}
