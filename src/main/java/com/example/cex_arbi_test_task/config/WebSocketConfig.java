package com.example.cex_arbi_test_task.config;

import okhttp3.ConnectionPool;
import okhttp3.Dispatcher;
import okhttp3.OkHttpClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import java.time.Duration;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.LinkedBlockingQueue;

@Configuration
public class WebSocketConfig {

    @Bean(name = "webSocketClient")
    @Primary
    public OkHttpClient webSocketClient() {
        // Специализированный клиент для WebSocket соединений
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
            100, // core pool size - много потоков для WebSocket
            500, // maximum pool size - максимум для множественных бирж
            120L, // keep alive time - дольше для WebSocket
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(10000), // большая очередь для WebSocket
            new ThreadPoolExecutor.CallerRunsPolicy()
        );
        
        Dispatcher dispatcher = new Dispatcher(executor);
        dispatcher.setMaxRequests(10000); // Очень много для WebSocket
        dispatcher.setMaxRequestsPerHost(1000); // Много соединений на хост

        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(500, 10, TimeUnit.MINUTES)) // Большой пул для WebSocket
                .dispatcher(dispatcher)
                .pingInterval(Duration.ofSeconds(15))
                .readTimeout(Duration.ofSeconds(0)) // Без таймаута для WebSocket
                .writeTimeout(Duration.ofSeconds(0))
                .connectTimeout(Duration.ofSeconds(30))
                .retryOnConnectionFailure(true) // Повторные попытки для WebSocket
                .build();
    }

    @Bean(name = "httpClient")
    public OkHttpClient httpClient() {
        // Отдельный клиент для HTTP запросов (загрузка символов и т.д.)
        ThreadPoolExecutor executor = new ThreadPoolExecutor(
            10, // core pool size
            50, // maximum pool size
            60L, // keep alive time
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(1000),
            new ThreadPoolExecutor.CallerRunsPolicy()
        );
        
        Dispatcher dispatcher = new Dispatcher(executor);
        dispatcher.setMaxRequests(1000);
        dispatcher.setMaxRequestsPerHost(100);

        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(50, 5, TimeUnit.MINUTES))
                .dispatcher(dispatcher)
                .readTimeout(Duration.ofSeconds(30))
                .writeTimeout(Duration.ofSeconds(30))
                .connectTimeout(Duration.ofSeconds(30))
                .retryOnConnectionFailure(true)
                .build();
    }
} 