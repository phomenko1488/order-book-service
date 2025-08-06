package com.example.cex_arbi_test_task.service;

import com.example.cex_arbi_test_task.model.OrderBook;
import com.example.cex_arbi_test_task.model.TokenType;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import okhttp3.*;
import okio.ByteString;
import org.jetbrains.annotations.NotNull;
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
 * Сервис для получения ордербуков с биржи CoinEx для SPOT и FUTURES пар X/USDT.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class CoinExOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 50; // CoinEx позволяет до 10 пар в одной подписке
    private static final String EXCHANGE_NAME = "COINEX";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 30; // Интервал отправки ping (меньше 60 секунд)
    private static final long PONG_TIMEOUT_SECONDS = 60; // Таймаут ожидания pong

    public OkHttpClient getClient() {
        // Создаем Dispatcher с увеличенным пулом потоков для множественных WebSocket
//        ThreadPoolExecutor executor = new ThreadPoolExecutor(
//                200, // core pool size - увеличено для WebSocket соединений
//                200, // maximum pool size - увеличено для множественных бирж
//                60L, // keep alive time
//                TimeUnit.SECONDS,
//                new LinkedBlockingQueue<>(5000), // увеличенная очередь для WebSocket
//                new ThreadPoolExecutor.CallerRunsPolicy() // rejection policy
//        );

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
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("CoinEx {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));

            activeSymbolsByType.put(type, symbols);
            for (int i = 0; i < symbolGroups.size(); i++) {
                int finalI = i;
                subscribeToSymbols(symbolGroups.get(finalI), type, finalI);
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
                ? "https://api.coinex.com/v1/market/ticker/all"
                : "https://api.coinex.com/perpetual/v1/market/list";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) throw new IOException("Unexpected code " + response);
            String content = response.body().string();
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            if (!"0".equals(responseData.get("code").toString())) {
                throw new IOException("CoinEx API error: " + responseData.get("message"));
            }
            if (instType.equals("SPOT")) {
                Map<String, Object> data = (Map<String, Object>) responseData.get("data");
                Map<String, Object> ticker = (Map<String, Object>) data.get("ticker");
                return ticker.keySet().stream()
                        .filter(symbol -> symbol.endsWith("USDT"))
                        .collect(Collectors.toList());
            } else {
                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) responseData.get("data");
                return symbolsData.stream()
                        .filter(symbol -> "USDT".equals(symbol.get("money")) && Boolean.TRUE.equals(symbol.get("available")))
                        .map(symbol -> (String) symbol.get("name"))
                        .collect(Collectors.toList());
            }
        } catch (Exception e) {
            log.error("Failed to load {} symbols for CoinEx: {}", instType, e.getMessage());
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
        String wsUrl = type.equals("SPOT")
                ? "wss://socket.coinex.com/v2/spot/public"
                : "wss://socket.coinex.com/v2/futures/public";
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastPongTime = System.currentTimeMillis();
                private boolean pongReceived = true; // Флаг для отслеживания получения pong

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("CoinEx WebSocket for group {} (type: {}, symbols: {}) connected", groupId, type, symbols);
                    List<List<Object>> marketList = new ArrayList<>();
                    for (String symbol : symbols) {
                        List<Object> objects = new ArrayList<>();
                        objects.add(symbol);
                        objects.add(10);
                        objects.add("0");
                        objects.add(true);
                        marketList.add(objects);
                    }
                    Map<String, Object> subscribeMessage = new HashMap<>();
                    subscribeMessage.put("method", "depth.subscribe");
                    subscribeMessage.put("params", Collections.singletonMap("market_list", marketList));
                    subscribeMessage.put("id", groupId + 1);
                    String subscribeJson;
                    try {
                        subscribeJson = objectMapper.writeValueAsString(subscribeMessage);
                    } catch (JsonProcessingException e) {
                        throw new RuntimeException(e);
                    }
                    log.info("CoinEx sending subscribe message: {}", subscribeJson);
                    boolean sent = webSocket.send(subscribeJson);
                    log.info("CoinEx subscribe message sent: {}", sent);
                    try {
                        sendPing(webSocket, groupId);
                    } catch (JsonProcessingException e) {
                        e.printStackTrace();
                    }
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Запускаем периодическую отправку ping и проверку pong
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Проверяем, получен ли pong в течение таймаута
                            if (currentTime - lastPongTime >= PONG_TIMEOUT_SECONDS * 1000 && !pongReceived) {
                                log.warn("CoinEx WS group {} (type: {}) did not receive pong, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No pong received");
                                return;
                            }
                            // Отправляем ping
                            String pingJson = sendPing(webSocket, groupId);
                            pongReceived = false; // Ожидаем новый pong
                            log.debug("CoinEx sent ping for group {} (type: {}): {}", groupId, type, pingJson);
                        } catch (Exception e) {
                            log.error("CoinEx failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("CoinEx received WebSocket text message for group {} (type: {}): {}", groupId, type, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (text.contains("pong")) {
                            lastPongTime = System.currentTimeMillis();
                            pongReceived = true;
                            log.debug("CoinEx received pong for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        if (!message.containsKey("method") || !message.containsKey("data") || !"depth.update".equals(message.get("method"))) {
                            log.debug("CoinEx received non-depth text message for group {}: {}", groupId, text);
                            return;
                        }
                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        String symbol = ((String) data.get("market")).toUpperCase();
                        if (!symbols.contains(symbol)) {
                            log.warn("CoinEx received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    symbol, groupId, type, symbols);
                            return;
                        }
                        Map<String, Object> depth = (Map<String, Object>) data.get("depth");
                        String timestamp = depth.get("updated_at").toString();
                        boolean isFull = Boolean.TRUE.equals(data.get("full"));
                        OrderBook orderBook = parseOrderBook(depth, symbol, type, timestamp, isFull);
//                        log.info("CoinEx received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("CoinEx error processing WebSocket text message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = decompressGzip(bytes);
//                        log.debug("CoinEx received WebSocket byte message for group {} (type: {}): {}", groupId, type, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (text.contains("pong")) {
                            lastPongTime = System.currentTimeMillis();
                            pongReceived = true;
                            log.debug("CoinEx received pong for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        if (!message.containsKey("method") || !message.containsKey("data") || !"depth.update".equals(message.get("method"))) {
                            log.debug("CoinEx received non-depth byte message for group {}: {}", groupId, text);
                            return;
                        }
                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        String symbol = ((String) data.get("market")).toUpperCase();
                        if (!symbols.contains(symbol)) {
                            log.warn("CoinEx received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    symbol, groupId, type, symbols);
                            return;
                        }
                        Map<String, Object> depth = (Map<String, Object>) data.get("depth");
                        String timestamp = depth.get("updated_at").toString();
                        boolean isFull = Boolean.TRUE.equals(data.get("full"));
                        OrderBook orderBook = parseOrderBook(depth, symbol, type, timestamp, isFull);
//                        log.info("CoinEx received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("CoinEx error processing WebSocket byte message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("CoinEx WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("CoinEx WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("CoinEx WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("CoinEx WS group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            });
        } catch (Exception e) {
            log.error("CoinEx failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    @NotNull
    private String sendPing(WebSocket webSocket, int groupId) throws JsonProcessingException {
        Map<String, Object> pingMessage = new HashMap<>();
        pingMessage.put("method", "server.ping");
        pingMessage.put("params", new HashMap<>());
        pingMessage.put("id", groupId + 1000);
        String pingJson = objectMapper.writeValueAsString(pingMessage);
        webSocket.send(pingJson);
        log.info("{} group sent ping {}", groupId, pingJson);
        return pingJson;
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
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                List<List<Object>> marketList = new ArrayList<>();
                for (String symbol : symbols) {
                    List<Object> objects = new ArrayList<>();
                    objects.add(symbol);
                    objects.add(10);
                    objects.add("0");
                    objects.add(true);
                    marketList.add(objects);
                }
                Map<String, Object> unsubscribeMessage = new HashMap<>();
                unsubscribeMessage.put("method", "depth.unsubscribe");
                unsubscribeMessage.put("params", Collections.singletonMap("market_list", marketList));
                unsubscribeMessage.put("id", groupId + 1);
                String unsubscribeJson = objectMapper.writeValueAsString(unsubscribeMessage);
                webSocket.send(unsubscribeJson);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("CoinEx unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("CoinEx failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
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
        log.info("CoinEx attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            startWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("CoinEx reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
        }
    }

    /**
     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_COINEX_TYPE_SYMBOL.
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
//            log.debug("CoinEx order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
        } catch (Exception e) {
            log.error("CoinEx failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Парсит данные ордербука из WebSocket-сообщения.
     *
     * @param data      данные сообщения (depth)
     * @param symbol    торговая пара
     * @param type      тип ("SPOT" или "FUTURES")
     * @param timestamp таймстамп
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
            orderBook.setLastUpdateId(Long.valueOf(timestamp));
            orderBook.setTimestamp(Calendar.getInstance());

            List<?> bidsData = (List<?>) data.get("bids");
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .map(bid -> (List<?>) bid)
                    .filter(bid -> bid.size() >= 2 && !bid.get(1).toString().equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(bid.get(0).toString(), bid.get(1).toString()))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<?> asksData = (List<?>) data.get("asks");
            List<OrderBook.OrderBookEntry> asks = asksData.stream()
                    .map(ask -> (List<?>) ask)
                    .filter(ask -> ask.size() >= 2 && !ask.get(1).toString().equals("0"))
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
                orderBook.setLastUpdateId(Long.valueOf(timestamp));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.valueOf(timestamp));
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
                if (bid.size() < 2) continue;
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
                if (ask.size() < 2) continue;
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
            } else {
                log.warn("CoinEx order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("CoinEx failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}