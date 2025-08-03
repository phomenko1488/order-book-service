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
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Log4j2
public class UnifiedOrderBookService {
    private final BackpackOrderBookService backpackService;
    private final BinanceOrderBookService binanceService;
    private final BingXOrderBookService bingXService;
    private final BitgetOrderBookService bitgetService;
    //    private final BitMartOrderBookService bitMartService;
//    private final BitmaxOrderBookService bitmaxService;
    private final BitrueOrderBookService bitrueService;
    private final BybitOrderBookService bybitService;
    private final CoinExOrderBookService coinExService;
    private final GateIOOrderBookService gateIOService;
    private final HuobiOrderBookService huobiService;
    private final KucoinOrderBookService kucoinService;
    private final LbankOrderBookService lbankService;
    private final MEXCOrderBookService mexcService;
    private final OKXOrderBookService okxService;
    private final PoloniexOrderBookService poloniexService;
    private final XTOrderBookService xtService;

    private final Map<String, ExchangeOrderBookService> exchangeServices = new ConcurrentHashMap<>();
    private final Map<String, Map<String, Set<String>>> activePairs = new ConcurrentHashMap<>();
    private final Map<String, Integer> symbolsPerStreamMap = new ConcurrentHashMap<>();

    @PostConstruct
    public void init() {
        exchangeServices.put("Binance", binanceService);
        exchangeServices.put("Backpack", backpackService);
        exchangeServices.put("BingX", bingXService);
        exchangeServices.put("Bitget", bitgetService);
//        exchangeServices.put("BitMart", bitMartService);
        exchangeServices.put("Bitrue", bitrueService);
        exchangeServices.put("Bybit", bybitService);
        exchangeServices.put("CoinEx", coinExService);
        exchangeServices.put("Gate.io", gateIOService);
        exchangeServices.put("Huobi", huobiService);
        exchangeServices.put("KuCoin", kucoinService);
        exchangeServices.put("LBank", lbankService);
        exchangeServices.put("MEXC", mexcService);
        exchangeServices.put("OKX", okxService);
        exchangeServices.put("Poloniex", poloniexService);
        exchangeServices.put("XT", xtService);

        symbolsPerStreamMap.put("Binance", 10);
        symbolsPerStreamMap.put("Backpack", 1);
        symbolsPerStreamMap.put("BingX", 10);
        symbolsPerStreamMap.put("Bitget", 10);
//        symbolsPerStreamMap.put("BitMart", 10);
        symbolsPerStreamMap.put("Bitrue", 25);
        symbolsPerStreamMap.put("Bybit", 10);
        symbolsPerStreamMap.put("CoinEx", 10);
        symbolsPerStreamMap.put("Gate.io", 1);
        symbolsPerStreamMap.put("Huobi", 10);
        symbolsPerStreamMap.put("KuCoin", 100);
        symbolsPerStreamMap.put("LBank", 100);
        symbolsPerStreamMap.put("MEXC", 1);
        symbolsPerStreamMap.put("OKX", 10);
        symbolsPerStreamMap.put("Poloniex", 1);
        symbolsPerStreamMap.put("XT", 10);

        // Инициализация всех сервисов
        ExecutorService executorService = Executors.newCachedThreadPool();
        exchangeServices.forEach((exchangeName, service) -> {
            if (service != null) {
                executorService.execute(()->{
                    service.init();
                    log.info("{} successfully inited", exchangeName);
                });
            }
        });
    }

    @Scheduled(fixedRate = 5 * 60 * 1000)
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
                    activePairs.computeIfAbsent(exchangeName, k -> new ConcurrentHashMap<>());
                    Set<String> oldPairs = activePairs.get(exchangeName).getOrDefault(type, new HashSet<>());

                    Set<String> addedPairs = newPairs.stream()
                            .filter(pair -> !oldPairs.contains(pair))
                            .collect(Collectors.toSet());
                    Set<String> removedPairs = oldPairs.stream()
                            .filter(pair -> !newPairs.contains(pair))
                            .collect(Collectors.toSet());

                    activePairs.get(exchangeName).put(type, new HashSet<>(newPairs));

                    log.info("Биржа: {}, Тип: {}, Добавлено: {}, Удалено: {}", exchangeName, type, addedPairs, removedPairs);

                    updateWebSocketSubscriptions(exchangeName, type, newPairs, addedPairs, removedPairs);
                }
            } catch (Exception e) {
                log.error("Ошибка обновления торговых пар для {}: {}", exchangeName, e.getMessage());
            }
        });
    }

    private void updateWebSocketSubscriptions(String exchangeName, String type, List<String> symbols, Set<String> addedPairs, Set<String> removedPairs) {
        try {
            ExchangeOrderBookService service = exchangeServices.get(exchangeName);
            if (service == null) return;

            int symbolsPerStream = symbolsPerStreamMap.getOrDefault(exchangeName, 10);
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += symbolsPerStream) {
                symbolGroups.add(symbols.subList(i, Math.min(i + symbolsPerStream, symbols.size())));
            }

            // Отписка от удаленных пар
            for (String removedPair : removedPairs) {
                for (int groupId = 0; groupId < symbolGroups.size(); groupId++) {
                    List<String> groupSymbols = symbolGroups.get(groupId);
                    if (groupSymbols.contains(removedPair)) {
                        service.unsubscribeFromSymbols(Collections.singletonList(removedPair), type, groupId);
                        log.info("Отписка от {} для {} {} group {}", removedPair, exchangeName, type, groupId);
                    }
                }
            }

            // Подписка на новые пары
            for (String addedPair : addedPairs) {
                boolean subscribed = false;
                for (int groupId = 0; groupId < symbolGroups.size(); groupId++) {
                    List<String> groupSymbols = symbolGroups.get(groupId);
                    if (groupSymbols.contains(addedPair)) {
                        service.subscribeToSymbols(groupSymbols, type, groupId);
                        log.info("Подписка на {} для {} {} group {}", addedPair, exchangeName, type, groupId);
                        subscribed = true;
                        break;
                    }
                }
                if (!subscribed) {
                    List<String> newGroup = Collections.singletonList(addedPair);
                    service.subscribeToSymbols(newGroup, type, symbolGroups.size());
                    symbolGroups.add(newGroup);
                    log.info("Создана новая группа для {} {}: {}", exchangeName, type, newGroup);
                }
            }

            // Обновление подписок для всех групп
            for (int groupId = 0; groupId < symbolGroups.size(); groupId++) {
                List<String> groupSymbols = symbolGroups.get(groupId);
                service.subscribeToSymbols(groupSymbols, type, groupId);
                log.info("Обновлена подписка для {} {} group {}: {}", exchangeName, type, groupId, groupSymbols);
            }
        } catch (Exception e) {
            log.error("Ошибка обновления подписок WebSocket для {} {}: {}", exchangeName, type, e.getMessage());
        }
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