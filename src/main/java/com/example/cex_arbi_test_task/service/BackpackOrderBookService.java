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
import java.util.concurrent.*;
import java.util.stream.Collectors;

@Service
@RequiredArgsConstructor
@Slf4j
public class BackpackOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient;
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final String EXCHANGE_NAME = "BACKPACK";
    private static final String SPOT_TYPE = "SPOT";
    private static final int SYMBOLS_PER_STREAM = 1;
    private static final long PING_INTERVAL_SECONDS = 20; // Backpack recommends <30 seconds
    private static final long MESSAGE_TIMEOUT_SECONDS = 30; // Timeout for receiving any message

    @Override
    public void init() {
        log.info("Initializing BackpackOrderBookService");
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put(SPOT_TYPE, getAllSupportedTokens(SPOT_TYPE));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for Backpack", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("Backpack {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));

            for (int i = 0; i < symbolGroups.size(); i++) {
                int groupId = i;
                subscribeToSymbols(symbolGroups.get(groupId), type, groupId);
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
        if (!type.equals(SPOT_TYPE)) {
            log.warn("Backpack does not support {} trading pairs", type);
            return Collections.emptyList();
        }
        String endpoint = "https://api.backpack.exchange/api/v1/markets";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
            log.debug("Backpack {} trading pairs response: {}", type, content);
            List<Map<String, String>> markets = objectMapper.readValue(content, List.class);
            List<String> tradingPairs = markets.stream()
//                    .filter(market -> market.get("quote") != null &&
//                            (market.get("quote").equals("USDT") || market.get("quote").equals("USDC")) &&
//                            "active".equalsIgnoreCase(market.get("status")))
                    .map(market -> market.get("symbol").replace("_", ""))
                    .map(String::toUpperCase)
                    .collect(Collectors.toList());
            log.info("Backpack fetched {} {} trading pairs: {}", tradingPairs.size(), type, tradingPairs);
            return tradingPairs;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for Backpack: {}", type, e.getMessage());
            return new ArrayList<>();
        }
    }
    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        String wsUrl = "wss://ws.backpack.exchange";
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastMessageTime = System.currentTimeMillis();
                private boolean messageReceived = true; // Flag to track message reception

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("Backpack WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
                    String subscribeMessage = String.format("{\"method\":\"SUBSCRIBE\",\"params\":[%s]}",
                            symbols.stream()
                                    .map(symbol -> String.format("\"depth.%s\"", symbol.replace("USDT", "_USDT").replace("USDC", "_USDC")))
                                    .collect(Collectors.joining(",")));
                    webSocket.send(subscribeMessage);
                    log.debug("Backpack sent subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Schedule ping and message timeout check
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Check if any message was received within timeout
                            if (currentTime - lastMessageTime >= MESSAGE_TIMEOUT_SECONDS * 1000 && !messageReceived) {
                                log.warn("Backpack WS for group {} (type: {}) did not receive any message, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No messages received");
                                return;
                            }
                            // Send ping
                            webSocket.send("{\"op\":\"ping\"}");
                            messageReceived = false; // Expect a server ping or data message
                            log.debug("Backpack sent ping for group {} (type: {})", groupId, type);
                        } catch (Exception e) {
                            log.error("Backpack failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("Backpack received WebSocket message for group {} (type: {}): {}", groupId, type, text);
                        lastMessageTime = System.currentTimeMillis();
                        messageReceived = true; // Mark message received
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (text.contains("ping")) {
                            webSocket.send("{\"op\":\"pong\"}");
                            log.debug("Backpack WS group {} (type: {}) received ping, sent pong", groupId, type);
                            return;
                        }
                        if (!message.containsKey("data")) {
                            log.debug("Backpack received non-data message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        String symbol = (String) data.get("s");
                        if (symbol == null) {
                            log.warn("Backpack received message with null symbol for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        String normalizedSymbol = symbol.replace("_", "").toUpperCase();
                        if (!symbols.contains(normalizedSymbol)) {
                            log.warn("Backpack received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    normalizedSymbol, groupId, type, symbols);
                            return;
                        }

                        OrderBook orderBook = parseOrderBook(data, normalizedSymbol, type, ((Number) data.getOrDefault("T", System.currentTimeMillis() * 1000)).longValue());
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("Backpack order book for {} (type: {}, group {}): empty bids and asks", normalizedSymbol, type, groupId);
                            return;
                        }
//                        log.info("Backpack received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                normalizedSymbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("Backpack error processing WebSocket message for group {} (type: {}): {}", groupId, type, text, e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("Backpack WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("Backpack WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("Backpack WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("Backpack WS for group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("Backpack failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage = String.format("{\"method\":\"UNSUBSCRIBE\",\"params\":[%s]}",
                        symbols.stream()
                                .map(symbol -> String.format("\"depth.%s\"", symbol.replace("USDT", "_USDT").replace("USDC", "_USDC")))
                                .collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("Backpack unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
            } catch (Exception e) {
                log.error("Backpack failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("Backpack attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            subscribeToSymbols(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("Backpack reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
        }
    }

    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", "").replace("USDC", ""));
            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("Backpack order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
        } catch (Exception e) {
            log.error("Backpack failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, long timestamp) {
        OrderBook orderBook = new OrderBook();
        orderBook.setExchange(EXCHANGE_NAME);
        orderBook.setSymbol(symbol);
        orderBook.setType(type);
        orderBook.setLastUpdateId(timestamp / 1000); // Convert microseconds to milliseconds
        orderBook.setTimestamp(Calendar.getInstance());

        List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("b", new ArrayList<>());
        List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                .filter(bid -> bid.size() >= 2 && !bid.get(1).equals("0"))
                .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
                .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                .limit(10)
                .collect(Collectors.toList());
        orderBook.setBids(bids);

        List<List<String>> asksData = (List<List<String>>) data.getOrDefault("a", new ArrayList<>());
        List<OrderBook.OrderBookEntry> asks = asksData.stream()
                .filter(ask -> ask.size() >= 2 && !ask.get(1).equals("0"))
                .map(ask -> new OrderBook.OrderBookEntry(ask.get(0), ask.get(1)))
                .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
                .limit(10)
                .collect(Collectors.toList());
        orderBook.setAsks(asks);

        return orderBook;
    }

    @Override
    public OrderBook getOrderBookFromRedis(String symbol, String type) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", "").replace("USDC", ""));
            Object obj = redisTemplate.opsForValue().get(key);
            if (obj instanceof OrderBook) {
                return (OrderBook) obj;
            } else {
                log.warn("Backpack order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("Backpack failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT);
    }
}