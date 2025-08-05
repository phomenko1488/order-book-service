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
 * Сервис для получения ордербуков с биржи OKX для SPOT и FUTURES пар X/USDT.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OKXOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 20; // Увеличено для оптимизации
    private static final String EXCHANGE_NAME = "OKX";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 20; // OKX recommends <30 seconds
    private static final long PONG_TIMEOUT_SECONDS = 30; // Timeout for receiving pong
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
        symbolsByType.put("FUTURES", getAllSupportedTokens("SWAP"));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for OKX", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("OKX {}: Created {} symbol groups, first symbol: {}, total symbols: {}", type, symbolGroups.size(),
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
     * @param instType тип инструмента ("SPOT" или "SWAP")
     * @return список торговых пар
     */
    @Override
    public List<String> getAllSupportedTokens(String instType) {
        String endpoint = String.format("https://www.okx.com/api/v5/public/instruments?instType=%s", instType);
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                if (response.code() == 429) {
                    log.warn("OKX {} HTTP 429, retrying after 100ms", instType);
                    Thread.sleep(100);
                    return getAllSupportedTokens(instType);
                }
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body().string();
//            log.info("OKX {} trading pairs response: {} symbols", instType, content.length());
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            if (!responseData.containsKey("data")) {
                log.error("OKX {} API response missing 'data' key: {}", instType, content);
                return new ArrayList<>();
            }
            List<Map<String, String>> instruments = (List<Map<String, String>>) responseData.get("data");
            List<String> symbols;
            if (instType.equals("SPOT")) {
                symbols = instruments.stream()
                        .filter(instrument -> "live".equals(instrument.get("state")))
                        .map(instrument -> instrument.get("instId"))
                        .filter(symbol -> symbol.endsWith("-USDT"))
                        .map(symbol -> symbol.replace("-", ""))
                        .collect(Collectors.toList());
            } else {
                symbols = instruments.stream()
                        .filter(instrument -> "live".equals(instrument.get("state")))
                        .map(instrument -> instrument.get("uly"))
                        .filter(symbol -> symbol.endsWith("-USDT"))
                        .map(symbol -> symbol.replace("-", ""))
                        .distinct() // Удаляем дубликаты для FUTURES
                        .collect(Collectors.toList());
            }
            log.info("OKX {} filtered {} symbols: {}", instType, symbols.size(), symbols);
            return symbols;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for OKX: {}", instType, e.getMessage());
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
            log.error("OKX supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        String wsUrl = "wss://ws.okx.com:8443/ws/v5/public";
        String wsKey = type + "_" + groupId;
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastPongTime = System.currentTimeMillis();
                private boolean pongReceived = true; // Flag to track pong reception

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("OKX WebSocket for group {} (type: {}, symbols: {}) connected", groupId, type, symbols);
                    String subscribeMessage = String.format("{\"op\":\"subscribe\",\"args\":[%s]}",
                            symbols.stream()
                                    .map(symbol -> String.format("{\"channel\":\"books\",\"instId\":\"%s\"}",
                                            symbol.replace("USDT", "-USDT")))
                                    .collect(Collectors.joining(",")));
                    log.debug("OKX sending subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    boolean sent = webSocket.send(subscribeMessage);
                    log.debug("OKX subscribe message sent for group {} (type: {}): {}", groupId, type, sent);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Schedule ping and pong timeout check
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Check if pong was received within timeout
                            if (currentTime - lastPongTime >= PONG_TIMEOUT_SECONDS * 1000 && !pongReceived) {
                                log.warn("OKX WS for group {} (type: {}) did not receive pong, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No pong received");
                                return;
                            }
                            // Send ping
                            webSocket.send("ping");
                            pongReceived = false; // Expect a new pong
                            log.debug("OKX sent ping for group {} (type: {})", groupId, type);
                        } catch (Exception e) {
                            log.error("OKX failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
                        log.debug("OKX received WebSocket message for group {} (type: {}): {}", groupId, type, text);
                        if (text.contains("pong")) {
                            lastPongTime = System.currentTimeMillis();
                            pongReceived = true;
                            log.debug("OKX received pong for group {} (type: {})", groupId, type);
                            return;
                        }
                        if (text.contains("ping")) {
                            webSocket.send("pong");
                            log.debug("OKX received server ping, sent pong for group {} (type: {})", groupId, type);
                            return;
                        }
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (message.containsKey("event") && message.get("event").equals("subscribe")) {
                            log.info("OKX subscription confirmed for group {} (type: {}): {}", groupId, type, message.get("arg"));
                            return;
                        }
                        if (message.containsKey("event") && message.get("event").equals("error")) {
                            log.error("OKX WebSocket error for group {} (type: {}): {}", groupId, type, message.get("msg"));
                            return;
                        }

                        if (!message.containsKey("arg") || !message.containsKey("data")) {
                            log.debug("OKX received non-data message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        Map<String, String> arg = (Map<String, String>) message.get("arg");
                        String channel = arg.get("channel");
                        if (!"books".equals(channel)) {
                            return;
                        }
                        String symbol = arg.get("instId").replace("-", "");
                        if (!symbols.contains(symbol)) {
                            log.warn("OKX received unexpected symbol {} for group {} (type: {}), expected: {}", symbol, groupId, type, symbols);
                            return;
                        }
                        List<Map<String, Object>> dataList = (List<Map<String, Object>>) message.get("data");
                        if (dataList.isEmpty()) {
                            return;
                        }
                        Map<String, Object> data = dataList.get(0);
                        boolean isSnapshot = "snapshot".equals(data.get("action"));
                        OrderBook orderBook = parseOrderBook(data, symbol, type, isSnapshot);
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("OKX order book for {} (type: {}, group: {}): empty bids and asks, skipping", symbol, type, groupId);
                            return;
                        }
//                        log.info("OKX received order book for {} (type: {}, group: {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("OKX error processing WebSocket message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    onMessage(webSocket, bytes.utf8());
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("OKX WebSocket error for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("OKX WebSocket for group {} (type: {}, symbols: {}) closing, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("OKX WebSocket for group {} (type: {}, symbols: {}) closed, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("OKX WS for group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("OKX failed to start WebSocket for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, e.getMessage());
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
        log.info("OKX attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            startWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("OKX reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_OKX_TYPE_SYMBOL.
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
//            log.debug("OKX order book for {} (type: {}) saved to Redis with key {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("OKX failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Парсит данные ордербука из WebSocket-сообщения.
     *
     * @param data      данные сообщения
     * @param symbol    торговая пара
     * @param type      тип ("SPOT" или "FUTURES")
     * @param isSnapshot true для snapshot, false для delta
     * @return объект OrderBook
     */
    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, boolean isSnapshot) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isSnapshot) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(Long.parseLong(data.getOrDefault("seqId", "0").toString()));
            orderBook.setTimestamp(Calendar.getInstance());

            List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("bids", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .filter(bid -> !bid.get(1).equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<List<String>> asksData = (List<List<String>>) data.getOrDefault("asks", new ArrayList<>());
            List<OrderBook.OrderBookEntry> asks = asksData.stream()
                    .filter(ask -> !ask.get(1).equals("0"))
                    .map(ask -> new OrderBook.OrderBookEntry(ask.get(0), ask.get(1)))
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
                orderBook.setLastUpdateId(Long.parseLong(data.getOrDefault("seqId", "0").toString()));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.parseLong(data.getOrDefault("seqId", "0").toString()));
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

            List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("bids", new ArrayList<>());
            for (List<String> bid : bidsData) {
                String price = bid.get(0);
                String size = bid.get(1);
                if (size.equals("0")) {
                    bidMap.remove(price);
                } else {
                    bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                }
            }

            List<List<String>> asksData = (List<List<String>>) data.getOrDefault("asks", new ArrayList<>());
            for (List<String> ask : asksData) {
                String price = ask.get(0);
                String size = ask.get(1);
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
            log.debug("OKX order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("OKX failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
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
            log.error("OKX supports only SPOT or FUTURES, received type: {}", type);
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
            log.error("OKX supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage = String.format("{\"op\":\"unsubscribe\",\"args\":[%s]}",
                        symbols.stream()
                                .map(symbol -> String.format("{\"channel\":\"books\",\"instId\":\"%s\"}",
                                        symbol.replace("USDT", "-USDT")))
                                .collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                log.info("OKX unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("OKX failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}