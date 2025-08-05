package com.example.cex_arbi_test_task.service;

import com.example.cex_arbi_test_task.model.OrderBook;
import com.example.cex_arbi_test_task.model.TokenType;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import okhttp3.*;
import okio.ByteString;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;

/**
 * Сервис для получения ордербуков с биржи XT для SPOT и FUTURES пар X/USDT.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class XTOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient =getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 25; // Увеличено для оптимизации (XT позволяет до 50 подписок)
    private static final String EXCHANGE_NAME = "XT";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 20; // XT recommends <30 seconds
    private static final long MESSAGE_TIMEOUT_SECONDS = 30; // Timeout for receiving any message
    public OkHttpClient getClient() {

        Dispatcher dispatcher = new Dispatcher();
        dispatcher.setMaxRequests(5000); // Увеличено для множественных WebSocket
        dispatcher.setMaxRequestsPerHost(5000); // Увеличено для бирж с множественными соединениями

        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(5000, 5, TimeUnit.MINUTES)) // Увеличено для WebSocket
                .dispatcher(dispatcher)
//                .pingInterval(Duration.ofSeconds(15)) // Пинг для поддержания веб-сокетов
                .readTimeout(Duration.ofSeconds(0)) // Без таймаута чтения для веб-сокетов
                .writeTimeout(Duration.ofSeconds(0))
                .connectTimeout(Duration.ofSeconds(30)) // Таймаут подключения
                .build();
    }
    /**
     * Инициализирует сервис, загружая торговые пары и устанавливая WebSocket-соединения.
     */
    public void init() {
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put("SPOT", getAllSupportedTokens("SPOT"));
        symbolsByType.put("FUTURES", getAllSupportedTokens("FUTURES"));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for XT", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("XT {}: Created {} symbol groups, first symbol: {}, total symbols: {}", type, symbolGroups.size(),
                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0), symbols.size());
            activeSymbolsByType.put(type, symbols);
            for (int i = 0; i < symbolGroups.size(); i++) {
                subscribeToSymbols(symbolGroups.get(i), type, i);
                try {
                    Thread.sleep(300);
                } catch (InterruptedException e) {
                    throw new RuntimeException(e);
                }
            }
        });
    }

    /**
     * Получает список активных торговых пар X/USDT для указанного типа (SPOT или FUTURES).
     *
     * @param instType тип инструмента ("SPOT" или "FUTURES")
     * @return список торговых пар
     */
    @Override
    public List<String> getAllSupportedTokens(String instType) {
        String endpoint = instType.equals("SPOT")
                ? "https://sapi.xt.com/v4/public/symbol"
                : "https://fapi.xt.com/future/market/v1/public/cg/contracts";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                if (response.code() == 429) {
                    log.warn("XT {} HTTP 429, retrying after 100ms", instType);
                    Thread.sleep(100);
                    return getAllSupportedTokens(instType);
                }
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body().string();
//            log.info("XT {} trading pairs response: {} symbols", instType, content.length());
            List<String> symbols;
            if (instType.equals("SPOT")) {
                Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
                if (!"0".equals(responseData.get("rc").toString())) {
                    throw new IOException("XT SPOT API error: " + responseData.get("mc"));
                }
                Map<String, Object> result = (Map<String, Object>) responseData.get("result");
                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) result.get("symbols");
                symbols = symbolsData.stream()
                        .filter(symbol -> "usdt".equalsIgnoreCase((String) symbol.get("quoteCurrency"))
                                && "ONLINE".equals(symbol.get("state"))
                                && Boolean.TRUE.equals(symbol.get("tradingEnabled")))
                        .map(symbol -> ((String) symbol.get("symbol")).replace("_", "").toUpperCase())
                        .collect(Collectors.toList());
            } else {
                List<Map<String, Object>> symbolsData = objectMapper.readValue(content, List.class);
                symbols = symbolsData.stream()
                        .filter(symbol -> "USDT".equalsIgnoreCase((String) symbol.get("target_currency")))
                        .map(symbol -> ((String) symbol.get("symbol")).replace("_", "").toUpperCase())
                        .collect(Collectors.toList());
            }
            log.info("XT {} filtered {} symbols: {}", instType, symbols.size(), symbols);
            return symbols;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for XT: {}", instType, e.getMessage());
            return new ArrayList<>();
        }
    }

    /**
     * Запускает WebSocket-соединение для группы символов.
     *
     * @param symbols список торговых пар
     * @param type    тип ("SPOT" или "FUTURES")
     * @param groupId идентификатор группы
     */
    private void startWebSocket(List<String> symbols, String type, int groupId) {
        if (!SPOT_TYPE.equals(type) && !FUTURES_TYPE.equals(type)) {
            log.error("XT supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        String wsUrl = type.equals("SPOT")
                ? "wss://stream.xt.com/public"
                : "wss://fstream.xt.com/ws/market";
        String wsKey = type + "_" + groupId;
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastMessageTime = System.currentTimeMillis();
                private boolean messageReceived = true; // Flag to track message reception

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("XT WebSocket for group {} (type: {}, symbols: {}) connected", groupId, type, symbols);
                    List<String> params = symbols.stream()
                            .map(symbol -> "depth@" + symbol.toLowerCase().replace("usdt", "_usdt") + ",10")
                            .collect(Collectors.toList());
                    Map<String, Object> subscribeMessage = new HashMap<>();
                    subscribeMessage.put("method", "subscribe");
                    subscribeMessage.put("params", params);
                    subscribeMessage.put("id", UUID.randomUUID().toString());
                    try {
                        String messageJson = objectMapper.writeValueAsString(subscribeMessage);
                        log.debug("XT sending subscribe message for group {} (type: {}): {}", groupId, type, messageJson);
                        boolean sent = webSocket.send(messageJson);
                        log.debug("XT subscribe message sent for group {} (type: {}): {}", groupId, type, sent);
                    } catch (Exception e) {
                        log.error("XT failed to send subscribe message for group {} (type: {}): {}", groupId, type, e.getMessage());
                    }
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Schedule ping and message timeout check
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Check if any message was received within timeout
                            if (currentTime - lastMessageTime >= MESSAGE_TIMEOUT_SECONDS * 1000 && !messageReceived) {
                                log.warn("XT WS for group {} (type: {}) did not receive any message, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No messages received");
                                return;
                            }
                            // Send ping
                            webSocket.send("ping");
                            messageReceived = false; // Expect a server ping or data message
                            log.debug("XT sent ping for group {} (type: {})", groupId, type);
                        } catch (Exception e) {
                            log.error("XT failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
                        log.debug("XT received WebSocket text message for group {} (type: {}): {}", groupId, type, text);
                        lastMessageTime = System.currentTimeMillis();
                        messageReceived = true; // Mark message received
                        if (text.contains("pong")) {
//                            webSocket.send("pong");
                            log.debug("XT received server pong for group {} (type: {})", groupId, type);
                            return;
                        }
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (message.containsKey("id") && message.containsKey("result")) {
                            log.info("XT subscription confirmed for group {} (type: {}): {}", groupId, type, message.get("result"));
                            return;
                        }
                        if (!"depth".equals(message.get("topic")) || !message.containsKey("data")) {
                            log.debug("XT received non-depth message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        String symbol = ((String) data.get("s")).replace("_", "").toUpperCase();
                        if (!symbols.contains(symbol)) {
                            log.warn("XT received unexpected symbol {} for group {} (type: {}), expected: {}", symbol, groupId, type, symbols);
                            return;
                        }
                        String updateId = data.get("i") != null ? data.get("i").toString() : "0";
                        String timestamp = data.get("t").toString();
                        boolean isSnapshot = data.containsKey("f") && (Boolean) data.get("f");
                        OrderBook orderBook = parseOrderBook(data, symbol, type, updateId, timestamp, isSnapshot);
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("XT order book for {} (type: {}, group: {}): empty bids and asks, skipping", symbol, type, groupId);
                            return;
                        }
                        log.info("XT received order book for {} (type: {}, group: {}): {} bids, {} asks",
                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("XT error processing WebSocket text message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = bytes.utf8();
                        lastMessageTime = System.currentTimeMillis();
                        messageReceived = true; // Mark message received
                        onMessage(webSocket, text);
                    } catch (Exception e) {
                        log.error("XT error processing WebSocket byte message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("XT WebSocket error for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("XT WebSocket for group {} (type: {}, symbols: {}): closing, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("XT WebSocket for group {} (type: {}, symbols: {}): closed, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("XT WS for group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("XT failed to start WebSocket for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    /**
     * Переподключает WebSocket в случае сбоя.
     *
     * @param symbols список торговых пар
     * @param type    тип ("SPOT" или "FUTURES")
     * @param groupId идентификатор группы
     */
    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("XT attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            startWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("XT reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_XT_TYPE_SYMBOL.
     *
     * @param orderBook ордербук для сохранения
     */
    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", ""));
            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("XT order book for {} (type: {}) saved to Redis with key {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("XT failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Парсит данные ордербука из WebSocket-сообщения.
     *
     * @param data      данные сообщения
     * @param symbol    торговая пара
     * @param type      тип ("SPOT" или "FUTURES")
     * @param updateId  идентификатор обновления
     * @param timestamp таймстамп
     * @param isSnapshot true для snapshot, false для delta
     * @return объект OrderBook
     */
    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, String updateId, String timestamp, boolean isSnapshot) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isSnapshot) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(Long.parseLong(updateId));
            orderBook.setTimestamp(Calendar.getInstance());

            List<?> bidsData = (List<?>) data.getOrDefault("b", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .map(bid -> (List<?>) bid)
                    .filter(bid -> !bid.get(1).toString().equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(bid.get(0).toString(), bid.get(1).toString()))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<?> asksData = (List<?>) data.getOrDefault("a", new ArrayList<>());
            List<OrderBook.OrderBookEntry> asks = asksData.stream()
                    .map(ask -> (List<?>) ask)
                    .filter(ask -> !ask.get(1).toString().equals("0"))
                    .map(ask -> new OrderBook.OrderBookEntry(ask.get(0).toString(), ask.get(1).toString()))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setAsks(asks);

            localOrderBooks.put(orderBookKey, orderBook);
        } else {
            orderBook = localOrderBooks.get(orderBookKey);
            if (orderBook == null) {
                orderBook = new OrderBook();
                orderBook.setExchange(EXCHANGE_NAME);
                orderBook.setSymbol(symbol);
                orderBook.setType(type);
                orderBook.setLastUpdateId(Long.parseLong(updateId));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.parseLong(updateId));
                orderBook.setTimestamp(Calendar.getInstance());
            }

            Map<String, OrderBook.OrderBookEntry> bidMap = orderBook.getBids() != null
                    ? orderBook.getBids().stream()
                    .collect(Collectors.toMap(OrderBook.OrderBookEntry::getPrice, entry -> entry, (e1, e2) -> e1))
                    : new HashMap<>();
            Map<String, OrderBook.OrderBookEntry> askMap = orderBook.getAsks() != null
                    ? orderBook.getAsks().stream()
                    .collect(Collectors.toMap(OrderBook.OrderBookEntry::getPrice, entry -> entry, (e1, e2) -> e1))
                    : new HashMap<>();

            List<?> bidsData = (List<?>) data.getOrDefault("b", new ArrayList<>());
            for (Object bidObj : bidsData) {
                List<?> bid = (List<?>) bidObj;
                String price = bid.get(0).toString();
                String size = bid.get(1).toString();
                if (size.equals("0")) {
                    bidMap.remove(price);
                } else {
                    bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                }
            }

            List<?> asksData = (List<?>) data.getOrDefault("a", new ArrayList<>());
            for (Object askObj : asksData) {
                List<?> ask = (List<?>) askObj;
                String price = ask.get(0).toString();
                String size = ask.get(1).toString();
                if (size.equals("0")) {
                    askMap.remove(price);
                } else {
                    askMap.put(price, new OrderBook.OrderBookEntry(price, size));
                }
            }

            List<OrderBook.OrderBookEntry> bids = bidMap.values().stream()
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<OrderBook.OrderBookEntry> asks = askMap.values().stream()
                    .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setAsks(asks);

            localOrderBooks.put(orderBookKey, orderBook);
        }

        return orderBook;
    }

    /**
     * Получает ордербук из Redis.
     *
     * @param symbol торговая пара (например, "BTCUSDT")
     * @param type   тип ("SPOT" или "FUTURES")
     * @return ордербук или null, если не найден
     */
    @Override
    public OrderBook getOrderBookFromRedis(String symbol, String type) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
            Object obj = redisTemplate.opsForValue().get(key);
            if (obj instanceof OrderBook) {
                return (OrderBook) obj;
            }
            log.debug("XT order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("XT failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    /**
     * Подписывается на группу символов.
     *
     * @param symbols список торговых пар
     * @param type    тип ("SPOT" или "FUTURES")
     * @param groupId идентификатор группы
     */
    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        if (!SPOT_TYPE.equals(type) && !FUTURES_TYPE.equals(type)) {
            log.error("XT supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        startWebSocket(symbols, type, groupId);
    }

    /**
     * Отписывается от группы символов.
     *
     * @param symbols список торговых пар
     * @param type    тип ("SPOT" или "FUTURES")
     * @param groupId идентификатор группы
     */
    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        if (!SPOT_TYPE.equals(type) && !FUTURES_TYPE.equals(type)) {
            log.error("XT supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                List<String> params = symbols.stream()
                        .map(symbol -> "depth@" + symbol.toLowerCase().replace("usdt", "_usdt") + ",10")
                        .collect(Collectors.toList());
                Map<String, Object> unsubscribeMessage = new HashMap<>();
                unsubscribeMessage.put("method", "unsubscribe");
                unsubscribeMessage.put("params", params);
                unsubscribeMessage.put("id", UUID.randomUUID().toString());
                String messageJson = objectMapper.writeValueAsString(unsubscribeMessage);
                webSocket.send(messageJson);
                log.info("XT unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("XT failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}