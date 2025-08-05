package com.example.cex_arbi_test_task.config;

import okhttp3.ConnectionPool;
import okhttp3.Dispatcher;
import okhttp3.OkHttpClient;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.LinkedBlockingQueue;

@Configuration
public class OkHttpConfig {

    @Bean
    public OkHttpClient okHttpClient() {
        // Создаем Dispatcher с увеличенным пулом потоков для множественных WebSocket
//        ThreadPoolExecutor executor = new ThreadPoolExecutor(
//            50, // core pool size - увеличено для WebSocket соединений
//            200, // maximum pool size - увеличено для множественных бирж
//            60L, // keep alive time
//            TimeUnit.SECONDS,
//            new LinkedBlockingQueue<>(5000), // увеличенная очередь для WebSocket
//            new ThreadPoolExecutor.CallerRunsPolicy() // rejection policy
//        );
        
        Dispatcher dispatcher = new Dispatcher();
        dispatcher.setMaxRequests(5000); // Увеличено для множественных WebSocket
        dispatcher.setMaxRequestsPerHost(500); // Увеличено для бирж с множественными соединениями

        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(200, 5, TimeUnit.MINUTES)) // Увеличено для WebSocket
                .dispatcher(dispatcher)
//                .pingInterval(Duration.ofSeconds(15)) // Пинг для поддержания веб-сокетов
                .readTimeout(Duration.ofSeconds(0)) // Без таймаута чтения для веб-сокетов
                .writeTimeout(Duration.ofSeconds(0))
                .connectTimeout(Duration.ofSeconds(30)) // Таймаут подключения
                .build();
    }
}