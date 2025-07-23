//package com.example.cex_arbi_test_task.service;
//
//import com.example.cex_arbi_test_task.model.OrderBook;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.slf4j.Slf4j;
//import okhttp3.OkHttpClient;
//import okhttp3.Request;
//import okhttp3.Response;
//import org.springframework.scheduling.annotation.Scheduled;
//import org.springframework.stereotype.Service;
//
//import java.io.IOException;
//import java.util.*;
//import java.util.concurrent.ConcurrentHashMap;
//import java.util.stream.Collectors;
//
///**
// * Сервис для отслеживания торговых пар и управления подписками на ордербуки.
// */
//@Service
//@RequiredArgsConstructor
//@Slf4j
//public class PairTrackerService {
//    private final List<ExchangeOrderBookService> exchangeServices;
//    private final ObjectMapper objectMapper;
//    private final OkHttpClient okHttpClient;
//    private final Map<String, Map<String, Set<String>>> trackedPairs = new ConcurrentHashMap<>();
//
//    /**
//     * Периодически обновляет список торговых пар для всех бирж (каждые 5 минут).
//     */
//    @Scheduled(fixedRate = 300_000)
//    public void updateTradingPairs() {
//        for (ExchangeOrderBookService service : exchangeServices) {
//            String exchangeName = service.getClass().getSimpleName().replace("OrderBookService", "");
//            updatePairsForExchange(service, exchangeName, "SPOT");
//            updatePairsForExchange(service, exchangeName, "FUTURES");
//        }
//    }
//
//    /**
//     * Обновляет торговые пары для конкретной биржи и типа.
//     * @param service сервис биржи
//     * @param exchangeName имя биржи
//     * @param type тип ("SPOT" или "FUTURES")
//     */
//    private void updatePairsForExchange(ExchangeOrderBookService service, String exchangeName, String type) {
//        try {
//            List<String> newPairs = fetchTradingPairs(service, type);
//            Map<String, Set<String>> exchangePairs = trackedPairs.computeIfAbsent(exchangeName, k -> new HashMap<>());
//            Set<String> currentPairs = exchangePairs.computeIfAbsent(type, k -> ConcurrentHashMap.newKeySet());
//
//            Set<String> addedPairs = newPairs.stream()
//                    .filter(pair -> !currentPairs.contains(pair))
//                    .collect(Collectors.toSet());
//            Set<String> removedPairs = currentPairs.stream()
//                    .filter(pair -> !newPairs.contains(pair))
//                    .collect(Collectors.toSet());
//
//            currentPairs.addAll(addedPairs);
//            currentPairs.removeAll(removedPairs);
//
//            log.info("Exchange: {}, Type: {}, Added: {}, Removed: {}", exchangeName, type, addedPairs, removedPairs);
//
//            if (!addedPairs.isEmpty() || !removedPairs.isEmpty()) {
//                service.init();
//            }
//        } catch (Exception e) {
//            log.error("Failed to update pairs for {} {}: {}", exchangeName, type, e.getMessage());
//        }
//    }
//
//    /**
//     * Загружает торговые пары через REST API биржи.
//     * @param service сервис биржи
//     * @param type тип ("SPOT" или "FUTURES")
//     * @return список торговых пар
//     */
//    private List<String> fetchTradingPairs(ExchangeOrderBookService service, String type) {
//        try {
//            String endpoint = "";
//            if (service instanceof BitgetOrderBookService) {
//                endpoint = String.format("https://www.okx.com/api/v5/public/instruments?instType=%s", type);
//            } else if (service instanceof BybitOrderBookService) {
//                endpoint = String.format("https://api.bybit.com/v5/market/tickers?category=%s", type.equals("SPOT") ? "spot" : "linear");
//            } else if (service instanceof BinanceOrderBookService) {
//                endpoint = type.equals("SPOT")
//                        ? "https://api.binance.com/api/v3/exchangeInfo"
//                        : "https://fapi.binance.com/fapi/v1/exchangeInfo";
//            } else if (service instanceof BitgetOrderBookService) {
//                endpoint = String.format("https://api.bitget.com/api/v2/%s/market/tickers",
//                        type.equals("SPOT") ? "spot" : "mix");
//            } else {
//                return new ArrayList<>();
//            }
//
//            Request request = new Request.Builder().url(endpoint).build();
//            try (Response response = okHttpClient.newCall(request).execute()) {
//                if (!response.isSuccessful()) throw new IOException("Unexpected code " + response);
//                Map<String, Object> responseData = objectMapper.readValue(response.body().string(), Map.class);
//
//                List<String> symbols = new ArrayList<>();
//                if (service instanceof OKXOrderBookService) {
//                    List<Map<String, String>> instruments = (List<Map<String, String>>) responseData.get("data");
//                    symbols = instruments.stream()
//                            .filter(instrument -> "live".equals(instrument.get("state")))
//                            .map(instrument -> instrument.get("instId").replace("-", ""))
//                            .filter(symbol -> symbol.endsWith("USDT"))
//                            .collect(Collectors.toList());
//                } else if (service instanceof BybitOrderBookService) {
//                    List<Map<String, String>> tickers = (List<Map<String, String>>) ((Map) responseData.get("result")).get("list");
//                    symbols = tickers.stream()
//                            .map(ticker -> ticker.get("symbol"))
//                            .filter(symbol -> symbol.endsWith("USDT"))
//                            .collect(Collectors.toList());
//                } else if (service instanceof BinanceOrderBookService) {
//                    List<Map<String, String>> symbolsData = (List<Map<String, String>>) responseData.get("symbols");
//                    symbols = symbolsData.stream()
//                            .filter(s -> s.get("status").equals("TRADING"))
//                            .map(s -> s.get("symbol"))
//                            .filter(symbol -> symbol.endsWith("USDT"))
//                            .collect(Collectors.toList());
//                } else if (service instanceof BitgetOrderBookService) {
//                    List<Map<String, String>> tickers = (List<Map<String, String>>) responseData.get("data");
//                    symbols = tickers.stream()
//                            .map(ticker -> ticker.get("symbol"))
//                            .filter(symbol -> symbol.endsWith("USDT") || symbol.endsWith("USDT_UMCBL"))
//                            .map(symbol -> symbol.replace("_UMCBL", ""))
//                            .collect(Collectors.toList());
//                }
//                return symbols;
//            }
//        } catch (Exception e) {
//            log.error("Failed to fetch trading pairs for {} {}: {}", service.getClass().getSimpleName(), type, e.getMessage());
//            return new ArrayList<>();
//        }
//    }
//}