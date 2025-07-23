package com.example.cex_arbi_test_task.config;

import okhttp3.ConnectionPool;
import okhttp3.Dispatcher;
import okhttp3.OkHttpClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

@Configuration
public class OkHttpConfig {

    @Bean
    public OkHttpClient okHttpClient() {
        Dispatcher dispatcher = new Dispatcher();
        dispatcher.setMaxRequests(10000000);
        dispatcher.setMaxRequestsPerHost(10000000);
        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(200, 10, TimeUnit.MINUTES))
                .dispatcher(dispatcher)
                .pingInterval(Duration.ofSeconds(30)) // Пинг каждые 30 секунд для поддержания соединения
                .build();
    }
}