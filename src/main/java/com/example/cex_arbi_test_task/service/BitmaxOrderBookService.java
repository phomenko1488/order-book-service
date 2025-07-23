//package com.example.cex_arbi_test_task.service;
//
//import com.example.cex_arbi_test_task.model.OrderBook;
//import com.example.cex_arbi_test_task.model.TokenType;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import jakarta.annotation.PostConstruct;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.slf4j.Slf4j;
//import okhttp3.*;
//import okio.ByteString;
//import org.springframework.data.redis.core.RedisTemplate;
//import org.springframework.stereotype.Service;
//
//import java.io.IOException;
//import java.util.*;
//import java.util.stream.Collectors;
//
///**
// * Сервис для получения ордербуков с биржи AscendEX (BitMax) для SPOT и FUTURES пар X/USDT.
// */
//@Service
//@RequiredArgsConstructor
//@Slf4j
//public class BitmaxOrderBookService implements ExchangeOrderBookService {
//    private final RedisTemplate<String, Object> redisTemplate;
//    private final ObjectMapper objectMapper = new ObjectMapper();
//    private final OkHttpClient okHttpClient;
//    private List<WebSocket> webSockets = new ArrayList<>();
//    private static final String EXCHANGE_NAME = "BITMAX";
//    private static final String SPOT_TYPE = "SPOT";
//    private static final String FUTURES_TYPE = "FUTURES";
//    private static final int SYMBOLS_PER_STREAM = 1;
//
//    /**
//     * Инициализирует сервис, загружая торговые пары и устанавливая WebSocket-соединения.
//     */
////    @PostConstruct
//    public void init() {
//        Map<String, List<String>> symbolsByType = new HashMap<>();
//        symbolsByType.put(SPOT_TYPE, getAllSupportedTokens(""));
////        symbolsByType.put(FUTURES_TYPE, fetchFuturesTradingPairs());
//
//        symbolsByType.forEach((type, symbols) -> {
//            if (symbols.isEmpty()) {
//                log.warn("No {} symbols found for BitMax", type);
//                return;
//            }
//            List<List<String>> symbolGroups = new ArrayList<>();
//            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
//                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
//            }
//            log.info("BitMax {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
//                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));
//
//            for (int i = 0; i < symbolGroups.size(); i++) {
//                int finalI = i;
//                startWebSocket(symbolGroups.get(finalI), type, finalI);
//                try {
//                    Thread.sleep(100L);
//                } catch (InterruptedException e) {
//                    throw new RuntimeException(e);
//                }
//            }
//        });
//    }
//
//    /**
//     * Получает список активных торговых пар X/USDT для SPOT.
//     *
//     * @return список торговых пар
//     */
//    @Override
//    public List<String> getAllSupportedTokens(String type) {
//        String endpoint = "https://ascendex.com/api/pro/v1/products";
//        Request request = new Request.Builder().url(endpoint).build();
//        try (Response response = okHttpClient.newCall(request).execute()) {
//            if (!response.isSuccessful()) {
//                throw new IOException("Unexpected code " + response);
//            }
//            String content = response.body() != null ? response.body().string() : "";
////            log.debug("BitMax SPOT trading pairs response: {}", content);
//
//            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
//            if (!Integer.valueOf(0).equals(responseData.get("code"))) {
//                throw new IOException("BitMax API error: " + responseData.getOrDefault("message", "Unknown error"));
//            }
//            List<Map<String, Object>> symbols = (List<Map<String, Object>>) responseData.getOrDefault("data", new ArrayList<>());
//            List<String> tradingPairs = symbols.stream()
//                    .filter(symbol -> "USDT".equalsIgnoreCase((String) symbol.get("quoteAsset")) && "Normal".equals(symbol.get("status")))
//                    .map(symbol -> ((String) symbol.get("symbol")).replace("/", ""))
//                    .collect(Collectors.toList());
//            log.info("BitMax fetched {} SPOT trading pairs: {}", tradingPairs.size(), tradingPairs);
//            return tradingPairs;
//        } catch (IOException e) {
//            log.error("Failed to load SPOT symbols for BitMax: {}", e.getMessage());
//            return new ArrayList<>();
//        }
//    }
//
//    /**
//     * Получает список активных торговых пар X/USDT для FUTURES.
//     *
//     * @return список торговых пар
//     */
//    private List<String> fetchFuturesTradingPairs() {
//        String endpoint = "https://ascendex.com/api/pro/v2/futures/contracts";
//        Request request = new Request.Builder().url(endpoint).build();
//        try (Response response = okHttpClient.newCall(request).execute()) {
//            if (!response.isSuccessful()) {
//                throw new IOException("Unexpected code " + response);
//            }
//            String content = response.body() != null ? response.body().string() : "";
////            log.debug("BitMax FUTURES trading pairs response: {}", content);
//
//            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
//            if (!Integer.valueOf(0).equals(responseData.get("code"))) {
//                throw new IOException("BitMax API error: " + responseData.getOrDefault("message", "Unknown error"));
//            }
//            List<Map<String, Object>> symbols = (List<Map<String, Object>>) responseData.getOrDefault("data", new ArrayList<>());
//            List<String> tradingPairs = symbols.stream()
//                    .filter(symbol -> "Perpetual".equals(symbol.get("contractType")) && "Normal".equals(symbol.get("statusCode")))
//                    .map(symbol -> ((String) symbol.get("displayName")).replace("/", ""))
//                    .collect(Collectors.toList());
//            log.info("BitMax fetched {} FUTURES trading pairs: {}", tradingPairs.size(), tradingPairs);
//            return tradingPairs;
//        } catch (IOException e) {
//            log.error("Failed to load FUTURES symbols for BitMax: {}", e.getMessage());
//            return new ArrayList<>();
//        }
//    }
//
//    /**
//     * Запускает WebSocket-соединение для группы символов.
//     *
//     * @param symbols список торговых пар
//     * @param type    тип ("SPOT" или "FUTURES")
//     * @param groupId идентификатор группы
//     */
//    private void startWebSocket(List<String> symbols, String type, int groupId) {
//        String wsUrl = "wss://ascendex.com/0/api/pro/v1/stream";
//        try {
//            Request request = new Request.Builder().url(wsUrl).build();
//            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
//                @Override
//                public void onOpen(WebSocket webSocket, Response response) {
//                    log.info("BitMax WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
//                    String subscribeMessage = String.format("{\"op\":\"sub\",\"args\":[%s]}",
//                            symbols.stream()
//                                    .map(symbol -> String.format("{\"id\":\"%s:depth\",\"ch\":\"%s\"}",
//                                            type.equals(FUTURES_TYPE) ? symbol.replace("USDT", "-PERP") : symbol,
//                                            type.equals(FUTURES_TYPE) ? "futures-depth:" + symbol.replace("USDT", "-PERP") : "depth:" + symbol))
//                                    .collect(Collectors.joining(",")));
//                    webSocket.send(subscribeMessage);
//                    log.debug("BitMax sent subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
//                    webSockets.add(webSocket);
//                }
//
//                @Override
//                public void onMessage(WebSocket webSocket, String text) {
//                    try {
//                        log.debug("BitMax received WebSocket message for group {} (type: {}): {}", groupId, type, text);
//                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
//                        String event = (String) message.get("m");
//                        if ("ping".equals(event)) {
//                            webSocket.send("{\"m\":\"pong\"}");
//                            log.debug("BitMax WS group {} (type: {}) received ping, sent pong", groupId, type);
//                            return;
//                        }
//                        if ("sub".equals(event)) {
//                            String id = (String) message.get("id");
//                            log.info("BitMax subscription confirmed for group {} (type: {}): {}", groupId, type, id);
//                            return;
//                        }
//                        if (!"depth-snapshot".equals(event) && !"depth".equals(event)) {
//                            log.debug("BitMax received non-data message for group {} (type: {}): {}", groupId, type, text);
//                            return;
//                        }
//                        String symbol = (String) message.get("symbol");
//                        if (symbol == null) {
//                            log.warn("BitMax received message with null symbol for group {} (type: {}): {}", groupId, type, text);
//                            return;
//                        }
//                        String normalizedSymbol = symbol.replace("/", "").replace("-PERP", "");
//                        // Verify symbol is in the subscribed group
//                        if (!symbols.contains(normalizedSymbol)) {
//                            log.warn("BitMax received unexpected symbol {} for group {} (type: {}), expected one of {}",
//                                    normalizedSymbol, groupId, type, symbols);
//                        }
//                        Map<String, Object> data = (Map<String, Object>) message.get("data");
//                        if (data == null) {
//                            log.warn("BitMax received message with null data for group {} (type: {}): {}", groupId, type, text);
//                            return;
//                        }
//                        long timestamp = ((Number) data.getOrDefault("ts", System.currentTimeMillis())).longValue();
//                        OrderBook orderBook = parseOrderBook(data, normalizedSymbol, type, timestamp);
//                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
//                            log.debug("BitMax order book for {} (type: {}, group {}): empty bids and asks", normalizedSymbol, type, groupId);
//                            return;
//                        }
//                        log.info("BitMax received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                normalizedSymbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
//                        saveToRedis(orderBook);
//                    } catch (Exception e) {
//                        log.error("BitMax error processing WebSocket message for group {} (type: {}): {}", groupId, type, text, e);
//                    }
//                }
//
//                @Override
//                public void onMessage(WebSocket webSocket, ByteString bytes) {
//                    log.warn("BitMax received unexpected binary WebSocket message for group {} (type: {})", groupId, type);
//                }
//
//                @Override
//                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
//                    log.error("BitMax WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
//                    webSockets.remove(webSocket);
//                    reconnect(symbols, type, groupId);
//                }
//
//                @Override
//                public void onClosing(WebSocket webSocket, int code, String reason) {
//                    log.warn("BitMax WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
//                    webSockets.remove(webSocket);
//                    reconnect(symbols, type, groupId);
//                }
//
//                @Override
//                public void onClosed(WebSocket webSocket, int code, String reason) {
//                    log.warn("BitMax WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
//                }
//            });
//        } catch (Exception e) {
//            log.error("BitMax failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
//            reconnect(symbols, type, groupId);
//        }
//    }
//
//    /**
//     * Переподключает WebSocket в случае сбоя.
//     *
//     * @param symbols список торговых пар
//     * @param type    тип ("SPOT" или "FUTURES")
//     * @param groupId идентификатор группы
//     */
//    private void reconnect(List<String> symbols, String type, int groupId) {
//        log.info("BitMax attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
//        try {
//            Thread.sleep(5000);
//            startWebSocket(symbols, type, groupId);
//        } catch (InterruptedException e) {
//            log.error("BitMax reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
//        }
//    }
//
//    /**
//     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_BITMAX_TYPE_SYMBOL.
//     *
//     * @param orderBook ордербук для сохранения
//     */
//    private void saveToRedis(OrderBook orderBook) {
//        try {
//            String key = String.format("ORDERBOOK_%s_%s_%s",
//                    EXCHANGE_NAME.toUpperCase(),
//                    orderBook.getType(),
//                    orderBook.getSymbol().replace("USDT", ""));
//            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("BitMax order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
//        } catch (Exception e) {
//            log.error("BitMax failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
//        }
//    }
//
//    /**
//     * Парсит данные ордербука из WebSocket-сообщения.
//     *
//     * @param data      данные сообщения
//     * @param symbol    торговая пара
//     * @param type      тип ("SPOT" или "FUTURES")
//     * @param timestamp временная метка
//     * @return объект OrderBook
//     */
//    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, long timestamp) {
//        OrderBook orderBook = new OrderBook();
//        orderBook.setExchange(EXCHANGE_NAME);
//        orderBook.setSymbol(symbol);
//        orderBook.setType(type);
//        orderBook.setLastUpdateId(timestamp);
//        orderBook.setTimestamp(Calendar.getInstance());
//
//        List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("bids", new ArrayList<>());
//        List<OrderBook.OrderBookEntry> bids = bidsData.stream()
//                .filter(bid -> bid.size() >= 2 && !bid.get(1).equals("0"))
//                .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
//                .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
//                .limit(100)
//                .collect(Collectors.toList());
//        orderBook.setBids(bids);
//
//        List<List<String>> asksData = (List<List<String>>) data.getOrDefault("asks", new ArrayList<>());
//        List<OrderBook.OrderBookEntry> asks = asksData.stream()
//                .filter(ask -> ask.size() >= 2 && !ask.get(1).equals("0"))
//                .map(ask -> new OrderBook.OrderBookEntry(ask.get(0), ask.get(1)))
//                .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
//                .limit(100)
//                .collect(Collectors.toList());
//        orderBook.setAsks(asks);
//
//        return orderBook;
//    }
//
//    /**
//     * Получает ордербук из Redis.
//     *
//     * @param symbol торговая пара (например, "BTCUSDT")
//     * @param type   тип ("SPOT" или "FUTURES")
//     * @return ордербук или null, если не найден
//     */
//    @Override
//    public OrderBook getOrderBookFromRedis(String symbol, String type) {
//        try {
//            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
//            Object obj = redisTemplate.opsForValue().get(key);
//            if (obj instanceof OrderBook) {
//                return (OrderBook) obj;
//            } else {
//                log.warn("BitMax order book for {} (type: {}) not found in Redis", symbol, type);
//                return null;
//            }
//        } catch (Exception e) {
//            log.error("BitMax failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
//            return null;
//        }
//    }
//
//
//    @Override
//    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
//
//    }
//
//    @Override
//    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
//
//    }
//
//    @Override
//    public List<TokenType> getSupportedTokenType() {
//        return List.of();
//    }
//}