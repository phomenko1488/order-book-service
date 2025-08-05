package com.example.cex_arbi_test_task.service;

import com.example.cex_arbi_test_task.model.OrderBook;
import com.example.cex_arbi_test_task.model.TokenType;
import lombok.RequiredArgsConstructor;
import lombok.extern.log4j.Log4j2;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Log4j2
public class UnifiedOrderBookService {
    private final Map<String, ExchangeOrderBookService> exchangeServices;
    private final Map<String, Integer> symbolsPerStreamMap;
    private final Map<String, Map<String, Set<String>>> activePairs = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        log.info("Инициализация UnifiedOrderBookService с биржами: {}", exchangeServices.keySet());
        
        // Инициализация всех сервисов
        ThreadPoolExecutor executorService = new ThreadPoolExecutor(
            2, // core pool size
            10, // maximum pool size
            60L, // keep alive time
            TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(50), // bounded queue
            new ThreadPoolExecutor.CallerRunsPolicy() // rejection policy
        );
        
        exchangeServices.forEach((exchangeName, service) -> {
            if (service != null) {
                executorService.execute(()->{
                    service.init();
                    log.info("{} successfully inited", exchangeName);
                });
            }
        });
    }

    @Scheduled(fixedRate = 5 * 60 * 1000,initialDelay = 5*60*1000)
    public void updateTradingPairs() {
        log.info("Обновление торговых пар для всех бирж");
        exchangeServices.forEach((exchangeName, service) -> {
            if (service == null) {
                log.warn("Сервис для биржи {} не реализован", exchangeName);
                return;
            }
            try {
                List<TokenType> supportedTypes = service.getSupportedTokenType();
                for (TokenType tokenType : supportedTypes) {
                    String type = tokenType.name();
                    List<String> newPairs = service.getAllSupportedTokens(type.equals("FUTURES") && exchangeName.equals("OKX") ? "SWAP" : type);
                    
                    // Получаем текущие активные пары
                    Set<String> currentPairs = getCurrentActivePairs(exchangeName, type);
                    
                    // Находим только изменения
                    Set<String> addedPairs = newPairs.stream()
                            .filter(pair -> !currentPairs.contains(pair))
                            .collect(Collectors.toSet());
                    Set<String> removedPairs = currentPairs.stream()
                            .filter(pair -> !newPairs.contains(pair))
                            .collect(Collectors.toSet());

                    // Обновляем только если есть изменения
                    if (!addedPairs.isEmpty() || !removedPairs.isEmpty()) {
                        log.info("Биржа: {}, Тип: {}, Добавлено: {}, Удалено: {}", 
                                exchangeName, type, addedPairs, removedPairs);
                        
                        // Обновляем подписки ТОЛЬКО для измененных пар
                        updateWebSocketSubscriptionsIncremental(exchangeName, type, addedPairs, removedPairs);
                        
                        // Обновляем список активных пар
                        updateActivePairs(exchangeName, type, newPairs);
                    } else {
                        log.debug("Биржа: {}, Тип: {} - изменений нет", exchangeName, type);
                    }
                }
            } catch (Exception e) {
                log.error("Ошибка обновления торговых пар для {}: {}", exchangeName, e.getMessage());
            }
        });
    }

    private Set<String> getCurrentActivePairs(String exchangeName, String type) {
        return activePairs.getOrDefault(exchangeName, new ConcurrentHashMap<>())
                .getOrDefault(type, new HashSet<>());
    }

    private void updateActivePairs(String exchangeName, String type, List<String> newPairs) {
        activePairs.computeIfAbsent(exchangeName, k -> new ConcurrentHashMap<>());
        activePairs.get(exchangeName).put(type, new HashSet<>(newPairs));
    }

    private void updateWebSocketSubscriptionsIncremental(String exchangeName, String type, 
                                                       Set<String> addedPairs, Set<String> removedPairs) {
        try {
            ExchangeOrderBookService service = exchangeServices.get(exchangeName);
            if (service == null) return;

            // Обрабатываем только удаленные пары
            for (String removedPair : removedPairs) {
                removePairFromSubscription(exchangeName, type, removedPair, service);
            }
            
            // Обрабатываем только добавленные пары
            for (String addedPair : addedPairs) {
                addPairToSubscription(exchangeName, type, addedPair, service);
            }
            
            // НЕ переподписываемся на существующие соединения!
        } catch (Exception e) {
            log.error("Ошибка обновления подписок WebSocket для {} {}: {}", exchangeName, type, e.getMessage());
        }
    }

    private void addPairToSubscription(String exchangeName, String type, String pair, ExchangeOrderBookService service) {
        // Для простоты создаем новую группу для каждой добавленной пары
        // В реальной реализации здесь была бы логика поиска оптимальной группы
        List<String> newGroup = Collections.singletonList(pair);
        int groupId = getNextGroupId(exchangeName, type);
        service.subscribeToSymbols(newGroup, type, groupId);
        log.info("Подписка на {} для {} {} group {}", pair, exchangeName, type, groupId);
    }

    private void removePairFromSubscription(String exchangeName, String type, String pair, ExchangeOrderBookService service) {
        // Для простоты отписываемся от пары
        // В реальной реализации здесь была бы логика поиска группы с этой парой
        List<String> pairToRemove = Collections.singletonList(pair);
        // Используем groupId = 0 как заглушку, в реальности нужно найти правильную группу
        service.unsubscribeFromSymbols(pairToRemove, type, 0);
        log.info("Отписка от {} для {} {}", pair, exchangeName, type);
    }

    private int getNextGroupId(String exchangeName, String type) {
        // Простая реализация - возвращаем текущее время как groupId
        // В реальной реализации здесь была бы логика отслеживания групп
        return (int) (System.currentTimeMillis() % Integer.MAX_VALUE);
    }

    public OrderBook getOrderBook(String exchange, String symbol, String type) {
        ExchangeOrderBookService service = exchangeServices.get(exchange);
        if (service != null) {
            return service.getOrderBookFromRedis(symbol, type);
        }
        log.warn("Биржа {} не поддерживается", exchange);
        return null;
    }
}