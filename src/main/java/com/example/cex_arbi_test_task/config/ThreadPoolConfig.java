package com.example.cex_arbi_test_task.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

@Configuration
@EnableAsync
public class ThreadPoolConfig {

    @Bean(name = "orderBookExecutor")
    public Executor orderBookExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(50); // Увеличено для множественных бирж
        executor.setMaxPoolSize(200); // Увеличено для WebSocket соединений
        executor.setQueueCapacity(2000); // Увеличено для множественных задач
        executor.setThreadNamePrefix("orderbook-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setKeepAliveSeconds(120); // Увеличено для WebSocket
        executor.initialize();
        return executor;
    }

    @Bean(name = "websocketExecutor")
    public Executor websocketExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(100); // Увеличено для множественных WebSocket
        executor.setMaxPoolSize(500); // Увеличено для всех бирж
        executor.setQueueCapacity(5000); // Увеличено для WebSocket задач
        executor.setThreadNamePrefix("websocket-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setKeepAliveSeconds(120); // Увеличено для WebSocket
        executor.initialize();
        return executor;
    }

    @Bean(name = "initializationExecutor")
    public Executor initializationExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(10); // Увеличено для параллельной инициализации
        executor.setMaxPoolSize(50); // Увеличено для множественных бирж
        executor.setQueueCapacity(500); // Увеличено для инициализации
        executor.setThreadNamePrefix("init-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setKeepAliveSeconds(60);
        executor.initialize();
        return executor;
    }

    @Bean(name = "pingExecutor")
    public Executor pingExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(20); // Для ping/pong операций
        executor.setMaxPoolSize(100); // Много ping для множественных WebSocket
        executor.setQueueCapacity(1000);
        executor.setThreadNamePrefix("ping-");
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.setKeepAliveSeconds(60);
        executor.initialize();
        return executor;
    }
} 