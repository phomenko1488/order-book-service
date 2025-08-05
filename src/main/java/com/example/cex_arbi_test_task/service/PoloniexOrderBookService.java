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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

/**
 * Сервис для получения ордербуков с биржи Poloniex для SPOT и FUTURES пар X/USDT.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class PoloniexOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient=getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 20; // Увеличено для оптимизации
    private static final String EXCHANGE_NAME = "POLONIEX";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 20; // Poloniex recommends <30 seconds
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
                log.warn("No {} symbols found for Poloniex", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("Poloniex {}: Created {} symbol groups, first symbol: {}, total symbols: {}", type, symbolGroups.size(),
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
                ? "https://api.poloniex.com/markets/ticker24h"
                : "https://futures-api.poloniex.com/api/v1/contracts/active";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                if (response.code() == 429) {
                    log.warn("Poloniex {} HTTP 429, retrying after 100ms", instType);
                    Thread.sleep(100);
                    return getAllSupportedTokens(instType);
                }
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body().string();
            log.info("Poloniex {} trading pairs response: {} symbols", instType, content.length());
            List<String> symbols;
            if (instType.equals("SPOT")) {
                List<Map<String, Object>> symbolsData = objectMapper.readValue(content, List.class);
                symbols = symbolsData.stream()
                        .map(symbol -> (String) symbol.get("symbol"))
                        .filter(symbol -> symbol.endsWith("_USDT"))
                        .map(symbol -> symbol.replace("_", ""))
                        .collect(Collectors.toList());
            } else {
                Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
                if (!"200000".equals(responseData.get("code").toString())) {
                    throw new IOException("Poloniex Futures API error: " + responseData.get("msg"));
                }
                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) responseData.get("data");
                symbols = symbolsData.stream()
                        .filter(symbol -> "USDT".equals(symbol.get("quoteCurrency")) && "Open".equals(symbol.get("status")))
                        .map(symbol -> ((String) symbol.get("symbol")).replace("PERP", ""))
                        .collect(Collectors.toList());
            }
            log.info("Poloniex {} filtered {} symbols: {}", instType, symbols.size(), symbols);
            return symbols;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for Poloniex: {}", instType, e.getMessage());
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
            log.error("Poloniex supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        String wsUrl = type.equals("SPOT")
                ? "wss://ws.poloniex.com/ws/public"
                : "wss://ws.poloniex.com/ws/v3/public";
        String wsKey = type + "_" + groupId;
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastMessageTime = System.currentTimeMillis();
                private boolean messageReceived = true; // Flag to track message reception

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("Poloniex WebSocket for group {} (type: {}, symbols: {}) connected", groupId, type, symbols);
                    String subscribeMessage = type.equals("SPOT")
                            ? String.format("{\"event\": \"subscribe\", \"channel\": [\"book\"], \"symbols\": [%s], \"depth\": 10}",
                            symbols.stream()
                                    .map(symbol -> "\"" + symbol.replace("USDT", "_USDT") + "\"")
                                    .collect(Collectors.joining(",")))
                            : String.format("{\"event\": \"subscribe\", \"channel\": [\"book\"], \"symbols\": [%s]}",
                            symbols.stream()
                                    .map(symbol -> "\"" + symbol + "PERP\"")
                                    .collect(Collectors.joining(",")));
                    log.debug("Poloniex sending subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    boolean sent = webSocket.send(subscribeMessage);
                    log.debug("Poloniex subscribe message sent for group {} (type: {}): {}", groupId, type, sent);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Schedule ping and message timeout check
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Check if any message was received within timeout
                            if (currentTime - lastMessageTime >= MESSAGE_TIMEOUT_SECONDS * 1000 && !messageReceived) {
                                log.warn("Poloniex WS for group {} (type: {}) did not receive any message, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No messages received");
                                return;
                            }
                            // Send ping
                            webSocket.send("{\"event\": \"ping\"}");
                            messageReceived = false; // Expect a server ping or data message
                            log.debug("Poloniex sent ping for group {} (type: {})", groupId, type);
                        } catch (Exception e) {
                            log.error("Poloniex failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("Poloniex received WebSocket text message for group {} (type: {}): {}", groupId, type, text);
                        lastMessageTime = System.currentTimeMillis();
                        messageReceived = true; // Mark message received

                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (message.containsKey("event") && "subscribe".equals(message.get("event"))) {
                            log.info("Poloniex subscription confirmed for group {} (type: {}): {}", groupId, type, message.get("symbols"));
                            return;
                        }
                        if (message.containsKey("event") && "error".equals(message.get("event"))) {
                            log.error("Poloniex WebSocket error for group {} (type: {}): {}", groupId, type, message.get("msg"));
                            return;
                        }
                        if (text.contains("pong")) {
//                            webSocket.send("pong");
                            log.debug("Poloniex received server pong for group {} (type: {})", groupId, type);
                            return;
                        }
                        if (!message.containsKey("channel") || !message.containsKey("data") || !"book".equals(message.get("channel"))) {
                            log.debug("Poloniex received non-book text message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        List<Map<String, Object>> dataList = (List<Map<String, Object>>) message.get("data");
                        if (dataList.isEmpty()) {
                            log.debug("Poloniex received empty data list for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        for (Map<String, Object> data : dataList) {
                            String symbol = type.equals("SPOT")
                                    ? ((String) data.get("symbol")).replace("_", "")
                                    : ((String) data.get("s")).replaceAll("_", "").replace("PERP", "");
                            if (!symbols.contains(symbol)) {
                                log.warn("Poloniex received unexpected symbol {} for group {} (type: {}), expected: {}", symbol, groupId, type, symbols);
                                continue;
                            }
                            String timestamp = data.get("ts").toString();
                            boolean isSnapshot = type.equals("SPOT") ? data.containsKey("seqNum") : data.containsKey("u");
                            OrderBook orderBook = parseOrderBook(data, symbol, type, timestamp, isSnapshot);
                            if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                                log.debug("Poloniex order book for {} (type: {}, group: {}): empty bids and asks, skipping", symbol, type, groupId);
                                continue;
                            }
//                            log.info("Poloniex received order book for {} (type: {}, group: {}): {} bids, {} asks",
//                                    symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                            saveToRedis(orderBook);
                        }
                    } catch (Exception e) {
                        log.error("Poloniex error processing WebSocket text message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = decompressGzip(bytes);
                        lastMessageTime = System.currentTimeMillis();
                        messageReceived = true; // Mark message received
                        onMessage(webSocket, text);
                    } catch (Exception e) {
                        log.error("Poloniex error processing WebSocket byte message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("Poloniex WebSocket error for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("Poloniex WebSocket for group {} (type: {}, symbols: {}) closing, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("Poloniex WebSocket for group {} (type: {}, symbols: {}) closed, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("Poloniex WS for group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("Poloniex failed to start WebSocket for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    /**
     * Декомпрессирует GZIP-сжатые данные.
     *
     * @param bytes входные байты
     * @return декомпрессированная строка
     * @throws IOException если декомпрессия не удалась
     */
    private String decompressGzip(ByteString bytes) throws IOException {
        ByteArrayInputStream bais = new ByteArrayInputStream(bytes.toByteArray());
        try (GZIPInputStream gis = new GZIPInputStream(bais);
             ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
            byte[] buffer = new byte[1024];
            int len;
            while ((len = gis.read(buffer)) != -1) {
                baos.write(buffer, 0, len);
            }
            return baos.toString("UTF-8");
        } catch (IOException e) {
            log.warn("GZIP decompression failed, trying raw string: {}", e.getMessage());
            return bytes.utf8(); // Fallback для несжатых данных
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
        log.info("Poloniex attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            startWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("Poloniex reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_POLONIEX_TYPE_SYMBOL.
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
//            log.debug("Poloniex order book for {} (type: {}) saved to Redis with key {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("Poloniex failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Парсит данные ордербука из WebSocket-сообщения.
     *
     * @param data      данные сообщения
     * @param symbol    торговая пара
     * @param type      тип ("SPOT" или "FUTURES")
     * @param timestamp  таймстамп
     * @param isSnapshot true для snapshot, false для delta
     * @return объект OrderBook
     */
    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, String timestamp, boolean isSnapshot) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isSnapshot) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(Long.parseLong(type.equals("SPOT") ? data.getOrDefault("seqNum", "0").toString() : data.getOrDefault("u", "0").toString()));
            orderBook.setTimestamp(Calendar.getInstance());

            List<?> bidsData = (List<?>) data.getOrDefault("bids", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .map(bid -> (List<?>) bid)
                    .filter(bid -> !bid.get(1).toString().equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(bid.get(0).toString(), bid.get(1).toString()))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<?> asksData = (List<?>) data.getOrDefault("asks", new ArrayList<>());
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
                orderBook.setLastUpdateId(Long.parseLong(type.equals("SPOT") ? data.getOrDefault("seqNum", "0").toString() : data.getOrDefault("u", "0").toString()));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.parseLong(type.equals("SPOT") ? data.getOrDefault("seqNum", "0").toString() : data.getOrDefault("u", "0").toString()));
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

            List<?> bidsData = (List<?>) data.getOrDefault("bids", new ArrayList<>());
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

            List<?> asksData = (List<?>) data.getOrDefault("asks", new ArrayList<>());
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
            log.debug("Poloniex order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("Poloniex failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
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
            log.error("Poloniex supports only SPOT or FUTURES, received type: {}", type);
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
            log.error("Poloniex supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage = type.equals("SPOT")
                        ? String.format("{\"event\": \"unsubscribe\", \"channel\": [\"book\"], \"symbols\": [%s]}",
                        symbols.stream()
                                .map(symbol -> "\"" + symbol.replace("USDT", "_USDT") + "\"")
                                .collect(Collectors.joining(",")))
                        : String.format("{\"event\": \"unsubscribe\", \"channel\": [\"book\"], \"symbols\": [%s]}",
                        symbols.stream()
                                .map(symbol -> "\"" + symbol + "PERP\"")
                                .collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                log.info("Poloniex unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("Poloniex failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}