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
 * Service for fetching spot and futures order books from KuCoin using Level2 Depth50.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class KucoinOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient =getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 100; // KuCoin allows up to 100 symbols per connection
    private static final String EXCHANGE_NAME = "KUCOIN";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final MediaType JSON = MediaType.parse("application/json; charset=utf-8");
    private static final long PING_INTERVAL_SECONDS = 10; // KuCoin recommends 10-15 seconds
    private static final long PONG_TIMEOUT_SECONDS = 20; // Timeout for receiving pong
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
     * Initializes the service by fetching spot and futures trading pairs and starting WebSocket connections.
     */
    public void init() {
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put("SPOT", getAllSupportedTokens("SPOT"));
        symbolsByType.put("FUTURES", getAllSupportedTokens("FUTURES"));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for KuCoin", type);
                return;
            }
            log.info("KuCoin {}: Fetched {} symbols: {}", type, symbols.size(), symbols);
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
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
     * Fetches active USDT trading pairs for the given type (SPOT or FUTURES).
     *
     * @param instType Instrument type ("SPOT" or "FUTURES")
     * @return List of trading pair symbols
     */
    @Override
    public List<String> getAllSupportedTokens(String instType) {
        String endpoint = instType.equals("SPOT")
                ? "https://api.kucoin.com/api/v1/symbols"
                : "https://api-futures.kucoin.com/api/v1/contracts/active";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                if (response.code() == 429) {
                    log.info("KuCoin {} HTTP 429, retrying after 100ms", instType);
                    Thread.sleep(100);
                    return getAllSupportedTokens(instType);
                }
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            if (!"200000".equals(responseData.getOrDefault("code", "").toString())) {
                throw new IOException("KuCoin API error: " + responseData.getOrDefault("msg", "Unknown error"));
            }
            List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) responseData.getOrDefault("data", new ArrayList<>());
            List<String> symbols = instType.equals("SPOT")
                    ? symbolsData.stream()
                    .filter(symbol -> "USDT".equalsIgnoreCase((String) symbol.get("quoteCurrency"))
                            && Boolean.TRUE.equals(symbol.get("enableTrading")))
                    .map(symbol -> ((String) symbol.get("symbol")).replace("-", ""))
                    .collect(Collectors.toList())
                    : symbolsData.stream()
                    .filter(symbol -> "USDT".equalsIgnoreCase((String) symbol.get("quoteCurrency")))
                    .map(symbol -> ((String) symbol.get("symbol")).replace("M", ""))
                    .collect(Collectors.toList());
            log.info("KuCoin fetched {} {} trading pairs: {}", symbols.size(), instType, symbols);
            return symbols;
        } catch (IOException | InterruptedException e) {
            log.error("Failed to load {} symbols for KuCoin: {}", instType, e.getMessage());
            return new ArrayList<>();
        }
    }

    /**
     * Retrieves a public WebSocket token via POST request.
     *
     * @param type Instrument type ("SPOT" or "FUTURES")
     * @return WebSocket URL with token
     */
    private String getWebSocketUrl(String type) {
        String endpoint = type.equals("SPOT")
                ? "https://api.kucoin.com/api/v1/bullet-public"
                : "https://api-futures.kucoin.com/api/v1/bullet-public";
        RequestBody body = RequestBody.create("", JSON);
        Request request = new Request.Builder().url(endpoint).post(body).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                if (response.code() == 429) {
                    log.warn("KuCoin {} HTTP 429, retrying after 100ms", type);
                    Thread.sleep(100);
                    return getWebSocketUrl(type);
                }
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
//            log.debug("KuCoin {} bullet-public response: {}", type, content);
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            if (!"200000".equals(responseData.getOrDefault("code", "").toString())) {
                throw new IOException("KuCoin bullet-public API error: " + responseData.getOrDefault("msg", "Unknown error"));
            }
            Map<String, Object> data = (Map<String, Object>) responseData.getOrDefault("data", new HashMap<>());
            String token = (String) data.getOrDefault("token", "");
            List<Map<String, Object>> instanceServers = (List<Map<String, Object>>) data.getOrDefault("instanceServers", new ArrayList<>());
            if (token.isEmpty() || instanceServers.isEmpty()) {
                log.warn("No token or instance servers in KuCoin {} response: {}, using default endpoint", type, content);
                return type.equals("SPOT") ? "wss://ws-api-spot.kucoin.com?token=" + token
                        : "wss://ws-api-futures.kucoin.com?token=" + token;
            }
            String wsEndpoint = (String) instanceServers.get(0).getOrDefault("endpoint", "");
            return wsEndpoint + "?token=" + token + "&[connectId=" + System.currentTimeMillis() + "]";
        } catch (IOException | InterruptedException e) {
            log.error("Failed to get KuCoin {} WebSocket token: {}", type, e.getMessage());
            return type.equals("SPOT") ? "wss://ws-api-spot.kucoin.com" : "wss://ws-api-futures.kucoin.com";
        }
    }

    /**
     * Sets up a WebSocket connection for a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT" or "FUTURES")
     * @param index   Group index
     */
    private void setupWebSocket(List<String> symbols, String type, int index) {
        String wsUrl = getWebSocketUrl(type);
        long connectId = System.currentTimeMillis() + index;
        String wsKey = type + "_" + index;
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
                private long lastPongTime = System.currentTimeMillis();
                private boolean pongReceived = true; // Flag to track pong reception

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("KuCoin WebSocket for {} (index: {}, symbols: {}) connected", type, index, symbols);
                    String topicPrefix = type.equals("SPOT") ? "/spotMarket/level2Depth50:" : "/contractMarket/level2Depth50:";
                    for (String symbol : symbols) {
                        String topic = topicPrefix + (type.equals("SPOT") ? symbol.replace("USDT", "-USDT") : symbol + "M");
                        String subscribeMessage = String.format(
                                "{\"id\":%d,\"type\":\"subscribe\",\"topic\":\"%s\",\"privateChannel\":false,\"response\":true}",
                                connectId, topic);
                        webSocket.send(subscribeMessage);
                        log.debug("KuCoin sent subscribe message for {} (index: {}, symbol: {}): {}", type, index, symbol, subscribeMessage);
                    }
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(index, webSocket);

                    // Schedule ping and pong timeout check
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            // Check if pong was received within timeout
                            if (currentTime - lastPongTime >= PONG_TIMEOUT_SECONDS * 1000 && !pongReceived) {
                                log.warn("KuCoin WS for {} (index: {}) did not receive pong, initiating reconnect", type, index);
                                webSocket.close(1000, "No pong received");
                                return;
                            }
                            // Send ping
                            String pingMessage = String.format("{\"id\":%d,\"type\":\"ping\"}", connectId);
                            webSocket.send(pingMessage);
                            pongReceived = false; // Expect a new pong
                            log.debug("KuCoin sent ping for {} (index: {}): {}", type, index, pingMessage);
                        } catch (Exception e) {
                            log.error("KuCoin failed to send ping for {} (index: {}): {}", type, index, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(index, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("KuCoin received WebSocket message for {} (index: {}): {}", type, index, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        String msgType = (String) message.getOrDefault("type", "");
                        if (text.contains("pong")) {
                            lastPongTime = System.currentTimeMillis();
                            pongReceived = true;
                            log.debug("KuCoin received pong for {} (index: {}): {}", type, index, text);
                            return;
                        }
                        if ("error".equals(msgType)) {
                            log.error("KuCoin WebSocket error for {} (index: {}): {}", type, index, message.get("data"));
                            webSocket.close(1000, "Error received");
                            reconnect(symbols, type, index);
                            return;
                        }
                        if (!message.containsKey("data") || !message.containsKey("topic")) {
                            return;
                        }
                        String topic = (String) message.get("topic");
                        if (!topic.startsWith("/spotMarket/level2Depth50:") && !topic.startsWith("/contractMarket/level2Depth50:")) {
                            return;
                        }
                        String symbol = topic.replace("/spotMarket/level2Depth50:", "")
                                .replace("/contractMarket/level2Depth50:", "")
                                .replace("M", "");
                        if (type.equals("SPOT")) {
                            symbol = symbol.replace("-USDT", "USDT");
                        }
//                        if (!symbols.contains(symbol)) {
//                            log.warn("KuCoin received unexpected symbol {} for {} (index: {}), expected one of {}",
//                                    symbol, type, index, symbols);
//                            return;
//                        }
                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        boolean isFull = data.containsKey("sequence") && data.get("sequence") != null;
                        OrderBook orderBook = parseOrderBook(data, symbol, type, isFull);
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("KuCoin order book for {} (type: {}, index: {}): empty bids and asks, skipping", symbol, type, index);
                            return;
                        }
//                        log.info("KuCoin received order book for {} (type: {}, index: {}): {} bids, {} asks",
//                                symbol, type, index, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("KuCoin error processing WebSocket message for {} (index: {}): {}", type, index, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = decompressGzip(bytes);
                        onMessage(webSocket, text);
                    } catch (Exception e) {
                        log.error("KuCoin error processing compressed WebSocket message for {} (index: {}): {}", type, index, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("KuCoin WebSocket error for {} (index: {}): {}", type, index, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(index);
                    stopPingScheduler(type, index);
                    reconnect(symbols, type, index);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("KuCoin WebSocket for {} (index: {}) closing, code: {}, reason: {}", type, index, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(index);
                    stopPingScheduler(type, index);
                    reconnect(symbols, type, index);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("KuCoin WebSocket for {} (index: {}) closed, code: {}, reason: {}", type, index, code, reason);
                    stopPingScheduler(type, index);
                }

                private void stopPingScheduler(String type, int index) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(index);
                    if (future != null) {
                        future.cancel(false);
                        pingScheduler.shutdown();
                        log.debug("KuCoin WS for {} (index: {}) ping scheduler stopped", type, index);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("KuCoin failed to start WebSocket for {} (index: {}): {}", type, index, e.getMessage());
            reconnect(symbols, type, index);
        }
    }

    /**
     * Subscribes to a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT" or "FUTURES")
     * @param groupId Group identifier
     */
    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        setupWebSocket(symbols, type, groupId);
    }

    /**
     * Unsubscribes from a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT" or "FUTURES")
     * @param groupId Group identifier
     */
    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                long connectId = System.currentTimeMillis() + groupId;
                String topicPrefix = type.equals("SPOT") ? "/spotMarket/level2Depth50:" : "/contractMarket/level2Depth50:";
                for (String symbol : symbols) {
                    String topic = topicPrefix + (type.equals("SPOT") ? symbol.replace("USDT", "-USDT") : symbol + "M");
                    String unsubscribeMessage = String.format(
                            "{\"id\":%d,\"type\":\"unsubscribe\",\"topic\":\"%s\",\"privateChannel\":false,\"response\":true}",
                            connectId, topic);
                    webSocket.send(unsubscribeMessage);
                    log.info("KuCoin unsubscribed from symbol {} (type: {}, group: {})", symbol, type, groupId);
                }
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("KuCoin failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    /**
     * Decompresses GZIP-compressed data.
     *
     * @param bytes Input bytes
     * @return Decompressed string
     * @throws IOException If decompression fails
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
            return bytes.utf8(); // Fallback for uncompressed data
        }
    }

    /**
     * Reconnects WebSocket on failure.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT" or "FUTURES")
     * @param index   Group index
     */
    private void reconnect(List<String> symbols, String type, int index) {
        log.info("KuCoin attempting to reconnect WebSocket for {} (index: {}) in 5 seconds...", type, index);
        try {
            Thread.sleep(5000);
            setupWebSocket(symbols, type, index);
        } catch (InterruptedException e) {
            log.error("KuCoin reconnect interrupted for {} (index: {}): {}", type, index, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Saves order book to Redis with key format ORDERBOOK_KUCOIN_TYPE_SYMBOL.
     *
     * @param orderBook Order book to save
     */
    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", ""));
            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("KuCoin order book for {} (type: {}) saved to Redis with key {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("KuCoin failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Parses order book from WebSocket message (level2Depth50).
     *
     * @param data   Message data
     * @param symbol Trading pair symbol
     * @param type   Instrument type ("SPOT" or "FUTURES")
     * @param isFull True for snapshot, false for delta
     * @return OrderBook object
     */
    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, boolean isFull) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isFull) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(Long.parseLong(data.getOrDefault("sequence", "0").toString()));
            orderBook.setTimestamp(Calendar.getInstance());

            List<List<Object>> bidsData = (List<List<Object>>) data.getOrDefault("bids", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .filter(bid -> bid.size() >= 2 && !String.valueOf(bid.get(1)).equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(String.valueOf(bid.get(0)), String.valueOf(bid.get(1))))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<List<Object>> asksData = (List<List<Object>>) data.getOrDefault("asks", new ArrayList<>());
            List<OrderBook.OrderBookEntry> asks = asksData.stream()
                    .filter(ask -> ask.size() >= 2 && !String.valueOf(ask.get(1)).equals("0"))
                    .map(ask -> new OrderBook.OrderBookEntry(String.valueOf(ask.get(0)), String.valueOf(ask.get(1))))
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
                orderBook.setLastUpdateId(Long.parseLong(data.getOrDefault("sequence", "0").toString()));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.parseLong(data.getOrDefault("sequence", "0").toString()));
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

            List<List<Object>> bidsData = (List<List<Object>>) data.getOrDefault("bids", new ArrayList<>());
            for (List<Object> bid : bidsData) {
                if (bid.size() < 2) continue;
                String price = String.valueOf(bid.get(0));
                String size = String.valueOf(bid.get(1));
                if (size.equals("0")) {
                    bidMap.remove(price);
                } else {
                    bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                }
            }

            List<List<Object>> asksData = (List<List<Object>>) data.getOrDefault("asks", new ArrayList<>());
            for (List<Object> ask : asksData) {
                if (ask.size() < 2) continue;
                String price = String.valueOf(ask.get(0));
                String size = String.valueOf(ask.get(1));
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
     * Retrieves order book from Redis.
     *
     * @param symbol Trading pair symbol (e.g., "BTCUSDT")
     * @param type   Instrument type ("SPOT" or "FUTURES")
     * @return OrderBook or null if not found
     */
    @Override
    public OrderBook getOrderBookFromRedis(String symbol, String type) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
            Object obj = redisTemplate.opsForValue().get(key);
            if (obj instanceof OrderBook) {
                return (OrderBook) obj;
            }
            log.debug("KuCoin order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("KuCoin failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}