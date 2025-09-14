package com.ecommerce.integration.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

@Data
@Component
@ConfigurationProperties(prefix = "integration")
public class IntegrationConfig {
    
    private Crm crm = new Crm();
    private Inventory inventory = new Inventory();
    private Kafka kafka = new Kafka();
    
    @Data
    public static class Crm {
        private String baseUrl = "http://localhost:3001";
        private Retry retry = new Retry();
        
        @Data
        public static class Retry {
            private int maxAttempts = 3;
            private long delay = 1000;
        }
    }
    
    @Data
    public static class Inventory {
        private String baseUrl = "http://localhost:3002";
        private int batchSize = 100;
        private int fetchInterval = 60000;
    }
    
    @Data
    public static class Kafka {
        private String bootstrapServers = "localhost:9092";
        private Topics topics = new Topics();
        
        @Data
        public static class Topics {
            private String customerData = "customer_data";
            private String inventoryData = "inventory_data";
        }
    }
}
