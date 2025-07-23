package com.example.cex_arbi_test_task.config;

import com.binance.connector.client.impl.SpotClientImpl;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class BinanceConfig {

    @Bean
    public SpotClientImpl binanceSpotClient() {
        // Публичные запросы не требуют ключей
        return new SpotClientImpl();
    }
}