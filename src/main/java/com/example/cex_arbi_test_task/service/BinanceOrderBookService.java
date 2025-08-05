package com.example.cex_arbi_test_task.service;

import com.example.cex_arbi_test_task.model.OrderBook;
import com.example.cex_arbi_test_task.model.TokenType;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import okhttp3.*;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class BinanceOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient;
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 20;
    private static final String EXCHANGE_NAME = "BINANCE";

    @Override
    public void init() {
        log.info("Initializing BinanceOrderBookService");
        activeSymbolsByType.put("SPOT", getAllSupportedTokens("SPOT"));
        activeSymbolsByType.put("FUTURES", getAllSupportedTokens("FUTURES"));

        activeSymbolsByType.forEach((type, symbols) -> {
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("Binance {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0));

            ExecutorService executorService = Executors.newCachedThreadPool();
            for (int i = 0; i < symbolGroups.size(); i++) {
                int groupId = i;
                executorService.execute(() -> subscribeToSymbols(symbolGroups.get(groupId), type, groupId));
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });
    }

    @Override
    public List<String> getAllSupportedTokens(String type) {
        String endpoint = type.equals("SPOT")
                ? "https://api.binance.com/api/v3/exchangeInfo"
                : "https://fapi.binance.com/fapi/v1/exchangeInfo";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body().string();
//            log.debug("Binance {} exchange info response: {}", type, content);
            Map<String, Object> exchangeData = objectMapper.readValue(content, Map.class);
            List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) exchangeData.get("symbols");
            List<String> symbols = symbolsData.stream()
                    .filter(s -> "TRADING".equals(s.get("status")))
                    .map(s -> (String) s.get("symbol"))
                    .filter(symbol -> symbol.endsWith("USDT"))
                    .map(String::toUpperCase)
                    .collect(Collectors.toList());
            log.info("Binance loaded {} {} trading symbols", symbols.size(), type);
            return symbols;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for Binance: {}", type, e.getMessage());
            return Collections.emptyList();
        }
    }

    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        String wsUrl = type.equals("SPOT")
                ? "wss://stream.binance.com:9443/stream"
                : "wss://fstream.binance.com/stream";
        try {
            String streams = symbols.stream()
                    .map(symbol -> symbol.toLowerCase() + "@depth10@100ms")
                    .collect(Collectors.joining("/"));
            String fullUrl = wsUrl + "?streams=" + streams;

            OkHttpClient client = new OkHttpClient.Builder()
                    .pingInterval(Duration.ofSeconds(30))
                    .build();
            Request request = new Request.Builder().url(fullUrl).build();

            WebSocket webSocket = client.newWebSocket(request, new WebSocketListener() {
                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("Binance WebSocket for {} group {} (symbols: {}) connected", type, groupId, symbols);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
                        log.debug("Binance received WebSocket message for {} group {}: {}", type, groupId, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);

                        // Обработка пинг-фрейма от Binance
                        if (text.contains("ping")) {
                            try {
                                String pongMessage = "{\"pong\":" + message.get("ping") + "}";
                                webSocket.send(pongMessage);
                                log.debug("Binance WS group {} (type: {}) received ping, sent pong: {}", groupId, type, pongMessage);
                            } catch (Exception e) {
                                log.error("Binance WS group {} (type: {}) failed to send pong: {}", groupId, type, e.getMessage());
                            }
                            return;
                        }

                        if (!message.containsKey("stream") || !message.containsKey("data")) {
//            log.debug("Binance received non-data message for {} group {}: {}", type, groupId, text);
                            return;
                        }

                        String stream = (String) message.get("stream");
                        Map<String, Object> dataMap = (Map<String, Object>) message.get("data");
                        // Проверяем наличие lastUpdateId для SPOT или u для FUTURES
                        if (stream == null || (!dataMap.containsKey("lastUpdateId") && !dataMap.containsKey("u"))) {
//            log.warn("Binance invalid data format for {} group {}: {}", type, groupId, text);
                            return;
                        }

                        String symbol = stream.split("@")[0].toUpperCase();
                        OrderBook orderBook = parseOrderBook(dataMap, symbol, type);
//                        log.info("Binance received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("Binance error processing WebSocket message for {} group {}: {}", type, groupId, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("Binance WebSocket error for {} group {}: {}", type, groupId, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("Binance WebSocket for {} group {} closing, code: {}, reason: {}", type, groupId, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("Binance WebSocket for {} group {} closed, code: {}, reason: {}", type, groupId, code, reason);
                }
            });
        } catch (Exception e) {
            log.error("Binance failed to start WebSocket for {} group {}: {}", type, groupId, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage = "{\"method\":\"UNSUBSCRIBE\",\"params\":[" +
                        symbols.stream()
                                .map(symbol -> "\"" + symbol.toLowerCase() + "@depth10@100ms\"")
                                .collect(Collectors.joining(",")) +
                        "],\"id\":1}";
                webSocket.send(unsubscribeMessage);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("Binance unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
            } catch (Exception e) {
                log.error("Binance failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("Binance attempting to reconnect WebSocket for {} group {} in 5 seconds...", type, groupId);
        try {
            Thread.sleep(5000);
            subscribeToSymbols(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("Binance reconnect interrupted for {} group {}: {}", type, groupId, e.getMessage());
        }
    }

    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", ""));
            redisTemplate.opsForValue().set(key, orderBook);
            log.info("Binance order book for {} (type: {}) saved to Redis with key: {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("Binance failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage(), e);
        }
    }

    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type) {
        OrderBook orderBook = new OrderBook();
        orderBook.setExchange(EXCHANGE_NAME);
        orderBook.setSymbol(symbol);
        orderBook.setType(type);
        // Используем lastUpdateId для SPOT, u для FUTURES
        orderBook.setLastUpdateId(Long.valueOf(data.getOrDefault("lastUpdateId", data.getOrDefault("u", "0")).toString()));
        orderBook.setTimestamp(Calendar.getInstance());

        String bidsKey = type.equals("FUTURES") ? "b" : "bids";
        List<List<String>> bidsData = (List<List<String>>) data.get(bidsKey);
        List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                .map(entry -> new OrderBook.OrderBookEntry(entry.get(0), entry.get(1)))
                .filter(entry -> !entry.getQuantity().equals("0"))
                .limit(10)
                .collect(Collectors.toList());
        orderBook.setBids(bids);

        String asksKey = type.equals("FUTURES") ? "a" : "asks";
        List<List<String>> asksData = (List<List<String>>) data.get(asksKey);
        List<OrderBook.OrderBookEntry> asks = asksData.stream()
                .map(entry -> new OrderBook.OrderBookEntry(entry.get(0), entry.get(1)))
                .filter(entry -> !entry.getQuantity().equals("0"))
                .limit(10)
                .collect(Collectors.toList());
        orderBook.setAsks(asks);

        return orderBook;
    }

    @Override
    public OrderBook getOrderBookFromRedis(String symbol, String type) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
            Object obj = redisTemplate.opsForValue().get(key);
            if (obj instanceof OrderBook) {
                return (OrderBook) obj;
            } else {
                log.warn("Binance order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("Binance failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}