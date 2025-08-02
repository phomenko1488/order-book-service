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
        // Создаем Dispatcher без жестких лимитов
        Dispatcher dispatcher = new Dispatcher(Executors.newCachedThreadPool());
        dispatcher.setMaxRequests(Integer.MAX_VALUE); // Убираем лимит на общее количество запросов
        dispatcher.setMaxRequestsPerHost(Integer.MAX_VALUE); // Убираем лимит на запросы на хост

        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(Integer.MAX_VALUE, 5, TimeUnit.MINUTES)) // Безлимитный пул соединений
                .dispatcher(dispatcher)
                .pingInterval(Duration.ofSeconds(15)) // Пинг для поддержания веб-сокетов
                .readTimeout(Duration.ofSeconds(0)) // Без таймаута чтения для веб-сокетов
                .writeTimeout(Duration.ofSeconds(0)) // Без таймаута записи
                .connectTimeout(Duration.ofSeconds(30)) // Таймаут подключения
                .build();
    }
}