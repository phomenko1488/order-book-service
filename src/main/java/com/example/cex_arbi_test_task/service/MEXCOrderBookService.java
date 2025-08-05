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
 * Сервис для получения ордербуков с биржи MEXC для SPOT и FUTURES пар X/USDT.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class MEXCOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 22;
    private static final int FUTURES_SYMBOLS_PER_STREAM = 1; // MEXC требует отдельное соединение на символ
    private static final String EXCHANGE_NAME = "MEXC";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 5; // MEXC recommends 5 seconds
    private static final long PONG_TIMEOUT_SECONDS = 10; // Timeout for receiving pong
    public OkHttpClient getClient() {

        Dispatcher dispatcher = new Dispatcher();
        dispatcher.setMaxRequests(5000); // Увеличено для множественных WebSocket
        dispatcher.setMaxRequestsPerHost(5000); // Увеличено для бирж с множественными соединениями

        return new OkHttpClient.Builder()
                .connectionPool(new ConnectionPool(5000, 24, TimeUnit.HOURS)) // Увеличено для WebSocket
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
                log.warn("No {} symbols found for MEXC", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            if (type.equals("SPOT")) {
                for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                    symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
                }
                log.info("MEXC {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                        symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));
                activeSymbolsByType.put(type, symbols);
                for (int i = 0; i < symbolGroups.size(); i++) {
                    subscribeToSymbols(symbolGroups.get(i), type, i);
                    try {
                        Thread.sleep(300);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                }
            } else {
                for (int i = 0; i < symbols.size(); i += FUTURES_SYMBOLS_PER_STREAM) {
                    symbolGroups.add(symbols.subList(i, Math.min(i + FUTURES_SYMBOLS_PER_STREAM, symbols.size())));
                }
                log.info("MEXC FUTURES {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                        symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));
                activeSymbolsByType.put(type, symbols);
                for (int i = 0; i < symbolGroups.size(); i++) {
                    subscribeToSymbols(symbolGroups.get(i), type, i);
                    try {
                        Thread.sleep(300);
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("subscribed to {} {}",i,symbolGroups.get(i).get(0));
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
                ? "https://api.mexc.com/api/v3/ticker/24hr"
                : "https://contract.mexc.com/api/v1/contract/detail";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) throw new IOException("Unexpected code " + response);
            String content = response.body().string();
            if (instType.equals("SPOT")) {
                List<Map<String, Object>> symbolsData = objectMapper.readValue(content, List.class);
                return symbolsData.stream()
                        .map(symbol -> (String) symbol.get("symbol"))
                        .filter(symbol -> symbol.endsWith("USDT"))
                        .collect(Collectors.toList());
            } else {
                Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) responseData.get("data");
                return symbolsData.stream()
                        .map(symbol -> (String) symbol.get("symbol"))
                        .filter(symbol -> symbol.endsWith("USDT"))
                        .collect(Collectors.toList());
            }
        } catch (Exception e) {
            log.error("Failed to load {} symbols for MEXC: {}", instType, e.getMessage());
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
        String wsUrl = type.equals("SPOT") ? "wss://wbs.mexc.com/ws" : "wss://contract.mexc.com/edge";
        String wsKey = type + "_" + groupId;
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastPongTime = System.currentTimeMillis();
                private boolean pongReceived = true; // Flag to track pong reception

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("MEXC WebSocket for group {} (type: {}, symbol: {}) connected", groupId, type, symbols.get(0));
                    String subscribeMessage;
                    if (type.equals("SPOT")) {
                        subscribeMessage = String.format("{\"method\":\"SUBSCRIPTION\",\"params\":[%s]}",
                                symbols.stream()
                                        .map(symbol -> "\"spot@public.limit.depth.v3.api@" + symbol + "@5\"")
                                        .collect(Collectors.joining(",")));
                    } else {
                        subscribeMessage = String.format("{\n" +
                                        "    \"method\":\"sub.depth.full\",\n" +
                                        "    \"param\":{\n" +
                                        "        \"symbol\":\"%s\",\n" +
                                        "        \"limit\":10\n" +
                                        "    }\n" +
                                        "}",
                                symbols.get(0));
                    }
                    log.debug("MEXC sending subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    boolean sent = webSocket.send(subscribeMessage);
                    log.debug("MEXC subscribe message sent for group {} (type: {}): {}", groupId, type, sent);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Schedule ping and pong timeout check
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Check if pong was received within timeout
                            if (currentTime - lastPongTime >= PONG_TIMEOUT_SECONDS * 1000 && !pongReceived) {
                                log.warn("MEXC WS for group {} (type: {}) did not receive pong, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No pong received");
                                return;
                            }
                            // Send ping
                            String pingMessage = "{\"method\":\"ping\"}";
                            webSocket.send(pingMessage);
                            pongReceived = false; // Expect a new pong
                            log.debug("MEXC sent ping for group {} (type: {}): {}", groupId, type, pingMessage);
                        } catch (Exception e) {
                            log.error("MEXC failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("MEXC received WebSocket text message for group {} (type: {}): {}", groupId, type, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (text.contains("PONG")) {
                            lastPongTime = System.currentTimeMillis();
                            pongReceived = true;
                            log.debug("MEXC received pong for group {} (type: {})", groupId, type);
                            return;
                        }
                        if (text.contains("ping")) {
                            webSocket.send("{\"method\":\"pong\"}");
                            log.debug("MEXC received server ping, sent pong for group {} (type: {})", groupId, type);
                            return;
                        }
                        String symbol;
                        Map<String, Object> result;
                        String timestamp;
                        boolean isFull;
                        if (type.equals("SPOT")) {
                            if (!message.containsKey("c") || !message.containsKey("d") || !message.get("c").toString().startsWith("spot@public.limit.depth.v3.api@")) {
                                log.debug("MEXC received non-data text message for group {} (type: {}): {}", groupId, type, text);
                                return;
                            }
                            symbol = ((String) message.get("s")).replace("_", "");
                            result = (Map<String, Object>) message.get("d");
                            timestamp = message.get("t").toString();
                            isFull = result.containsKey("version");
                        } else {
                            if (!message.containsKey("channel") || !message.get("channel").equals("push.depth.full") || !message.containsKey("data")) {
                                log.debug("MEXC received non-data text message for group {} (type: {}): {}", groupId, type, text);
                                return;
                            }
                            symbol = ((String) message.get("symbol")).replace("_", "");
                            result = (Map<String, Object>) message.get("data");
                            timestamp = message.get("ts").toString();
                            isFull = result.containsKey("version");
                        }
//                        if (!symbols.contains(symbol)) {
//                            log.warn("MEXC received unexpected symbol {} for group {} (type: {}), expected: {}", symbol, groupId, type, symbols);
//                            return;
//                        }
                        OrderBook orderBook = parseOrderBook(result, symbol, type, timestamp, isFull);
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("MEXC order book for {} (type: {}, group: {}): empty bids and asks, skipping", symbol, type, groupId);
                            return;
                        }
//                        log.info("MEXC received order book for {} (type: {}, group: {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("MEXC error processing WebSocket text message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = decompressGzip(bytes);
                        onMessage(webSocket, text);
                    } catch (Exception e) {
                        log.error("MEXC error processing WebSocket byte message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("MEXC WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("MEXC WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("MEXC WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("MEXC WS for group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("MEXC failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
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
        log.info("MEXC attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            startWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("MEXC reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_MEXC_TYPE_SYMBOL.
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
//            log.debug("MEXC order book for {} (type: {}) saved to Redis with key {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("MEXC failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Парсит данные ордербука из WebSocket-сообщения.
     *
     * @param data      данные сообщения
     * @param symbol    торговая пара
     * @param type      тип ("SPOT" или "FUTURES")
     * @param timestamp таймстамп для спота или фьючерсов
     * @param isFull    true для snapshot, false для delta
     * @return объект OrderBook
     */
    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, String timestamp, boolean isFull) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isFull) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(Long.parseLong(timestamp));
            orderBook.setTimestamp(Calendar.getInstance());

            List<?> bidsData = (List<?>) data.getOrDefault("bids", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids;
            if (type.equals("SPOT")) {
                bids = bidsData.stream()
                        .map(bid -> (Map<String, Object>) bid)
                        .filter(bid -> !bid.get("v").toString().equals("0"))
                        .map(bid -> new OrderBook.OrderBookEntry(bid.get("p").toString(), bid.get("v").toString()))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            } else {
                bids = bidsData.stream()
                        .map(bid -> (List<?>) bid)
                        .filter(bid -> !bid.get(1).toString().equals("0"))
                        .map(bid -> new OrderBook.OrderBookEntry(bid.get(0).toString(), bid.get(1).toString()))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            }
            orderBook.setBids(bids);

            List<?> asksData = (List<?>) data.getOrDefault("asks", new ArrayList<>());
            List<OrderBook.OrderBookEntry> asks;
            if (type.equals("SPOT")) {
                asks = asksData.stream()
                        .map(ask -> (Map<String, Object>) ask)
                        .filter(ask -> !ask.get("v").toString().equals("0"))
                        .map(ask -> new OrderBook.OrderBookEntry(ask.get("p").toString(), ask.get("v").toString()))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            } else {
                asks = asksData.stream()
                        .map(ask -> (List<?>) ask)
                        .filter(ask -> !ask.get(1).toString().equals("0"))
                        .map(ask -> new OrderBook.OrderBookEntry(ask.get(0).toString(), ask.get(1).toString()))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            }
            orderBook.setAsks(asks);

            localOrderBooks.put(orderBookKey, orderBook);
        } else {
            orderBook = localOrderBooks.get(orderBookKey);
            if (orderBook == null) {
                orderBook = new OrderBook();
                orderBook.setExchange(EXCHANGE_NAME);
                orderBook.setSymbol(symbol);
                orderBook.setType(type);
                orderBook.setLastUpdateId(Long.parseLong(timestamp));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.parseLong(timestamp));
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
            if (type.equals("SPOT")) {
                for (Object bidObj : bidsData) {
                    Map<String, Object> bid = (Map<String, Object>) bidObj;
                    String price = bid.get("p").toString();
                    String size = bid.get("v").toString();
                    if (size.equals("0")) {
                        bidMap.remove(price);
                    } else {
                        bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                    }
                }
            } else {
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
            }

            List<?> asksData = (List<?>) data.getOrDefault("asks", new ArrayList<>());
            if (type.equals("SPOT")) {
                for (Object askObj : asksData) {
                    Map<String, Object> ask = (Map<String, Object>) askObj;
                    String price = ask.get("p").toString();
                    String size = ask.get("v").toString();
                    if (size.equals("0")) {
                        askMap.remove(price);
                    } else {
                        askMap.put(price, new OrderBook.OrderBookEntry(price, size));
                    }
                }
            } else {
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
            log.debug("MEXC order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("MEXC failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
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
            log.error("MEXC supports only SPOT or FUTURES, received type: {}", type);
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
            log.error("MEXC supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage;
                if (type.equals("SPOT")) {
                    unsubscribeMessage = String.format("{\"method\":\"UNSUBSCRIPTION\",\"params\":[%s]}",
                            symbols.stream()
                                    .map(symbol -> "\"spot@public.limit.depth.v3.api@" + symbol + "@5\"")
                                    .collect(Collectors.joining(",")));
                } else {
                    unsubscribeMessage = String.format("{\n" +
                                    "    \"method\":\"unsub.depth\",\n" +
                                    "    \"param\":{\n" +
                                    "        \"symbol\":\"%s\",\n" +
                                    "        \"compress\":true\n" +
                                    "    }\n" +
                                    "}",
                            symbols.get(0));
                }
                webSocket.send(unsubscribeMessage);
                log.info("MEXC unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("MEXC failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}