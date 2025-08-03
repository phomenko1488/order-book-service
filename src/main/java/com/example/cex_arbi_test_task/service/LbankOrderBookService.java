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
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

/**
 * Service for fetching spot order books from LBank using depth|100, based on provided documentation.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class LbankOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient;
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final String EXCHANGE_NAME = "LBANK";
    private static final String TYPE = "SPOT";
    private static final int SYMBOLS_PER_STREAM = 100; // LBank allows multiple symbols per connection
    private static final int ORDERBOOK_DEPTH = 10; // Reduced to 10 for consistency
    private static final DateTimeFormatter TS_FORMATTER = DateTimeFormatter
            .ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS")
            .withZone(ZoneId.of("UTC"));
    private static final long PING_INTERVAL_SECONDS = 10; // Send pings every 10 seconds
    private static final long PONG_TIMEOUT_SECONDS = 20; // Timeout for receiving pong

    /**
     * Initializes the service by fetching spot trading pairs and starting WebSocket connections.
     */
    public void init() {
        List<String> symbols = getAllSupportedTokens("");
        if (symbols.isEmpty()) {
            log.warn("No spot symbols found for LBank");
            return;
        }
        log.info("LBank SPOT: Fetched {} symbols: {}", symbols.size(), symbols);
        List<List<String>> symbolGroups = new ArrayList<>();
        for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
            symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
        }
        activeSymbolsByType.put(TYPE, symbols);
        for (int i = 0; i < symbolGroups.size(); i++) {
            subscribeToSymbols(symbolGroups.get(i), TYPE, i);
        }
    }

    /**
     * Fetches active USDT spot trading pairs.
     *
     * @param type Ignored since LBank supports only SPOT
     * @return List of trading pair symbols
     */
    @Override
    public List<String> getAllSupportedTokens(String type) {
        String endpoint = "https://api.lbank.info/v2/currencyPairs.do";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            if (!"Success".equals(responseData.getOrDefault("msg", ""))) {
                throw new IOException("LBank API error: " + responseData.getOrDefault("msg", "Unknown error"));
            }
            List<String> symbols = ((List<String>) responseData.getOrDefault("data", new ArrayList<>())).stream()
                    .filter(symbol -> symbol.endsWith("_usdt"))
                    .map(symbol -> symbol.replace("_usdt", "").toUpperCase() + "USDT")
                    .collect(Collectors.toList());
            log.info("LBank fetched {} SPOT trading pairs: {}", symbols.size(), symbols);
            return symbols;
        } catch (IOException e) {
            log.error("Failed to load SPOT symbols for LBank: {}", e.getMessage());
            return new ArrayList<>();
        }
    }

    /**
     * Sets up a WebSocket connection for a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT")
     * @param index   Group index
     */
    private void setupWebSocket(List<String> symbols, String type, int index) {
        if (!TYPE.equals(type)) {
            log.error("LBank supports only SPOT, received type: {}", type);
            return;
        }
        String wsUrl = "wss://www.lbkex.net/ws/V2/";
        String wsKey = type + "_" + index;
        Request request = new Request.Builder().url(wsUrl).build();
        WebSocketListener listener = new WebSocketListener() {
            private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();
            private long lastPongTime = System.currentTimeMillis();
            private String lastPingIdSent = null;
            private boolean pongReceived = true; // Flag to track pong reception

            @Override
            public void onOpen(WebSocket webSocket, Response response) {
                log.info("LBank WebSocket for SPOT (index: {}, symbols: {}) connected", index, symbols);
                for (String symbol : symbols) {
                    String formattedSymbol = symbol.replace("USDT", "").toLowerCase() + "_usdt";
                    String subscribeMessage = String.format(
                            "{\"action\":\"subscribe\",\"subscribe\":\"depth\",\"depth\":\"%d\",\"pair\":\"%s\"}",
                            ORDERBOOK_DEPTH, formattedSymbol);
                    webSocket.send(subscribeMessage);
                    log.debug("LBank sent subscribe message for SPOT (index: {}, symbol: {}): {}", index, symbol, subscribeMessage);
                }
                webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(index, webSocket);

                // Schedule ping and pong timeout check
                ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                    try {
                        long currentTime = System.currentTimeMillis();
                        // Check if pong was received within timeout
                        if (currentTime - lastPongTime >= PONG_TIMEOUT_SECONDS * 1000 && !pongReceived) {
                            log.warn("LBank WS for SPOT (index: {}) did not receive pong, initiating reconnect", index);
                            webSocket.close(1000, "No pong received");
                            return;
                        }
                        // Send ping
                        String pingId = String.valueOf(currentTime);
                        String pingMessage = String.format("{\"action\":\"ping\",\"ping\":\"%s\"}", pingId);
                        webSocket.send(pingMessage);
                        lastPingIdSent = pingId;
                        pongReceived = false; // Expect a new pong
                        log.debug("LBank sent ping for SPOT (index: {}): {}", index, pingMessage);
                    } catch (Exception e) {
                        log.error("LBank failed to send ping for SPOT (index: {}): {}", index, e.getMessage());
                    }
                }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(index, pingFuture);
            }

            @Override
            public void onMessage(WebSocket webSocket, String text) {
                try {
//                    log.debug("LBank received WebSocket message for SPOT (index: {}): {}", index, text);
                    Map<String, Object> message = objectMapper.readValue(text, Map.class);
                    if (message.containsKey("action")) {
                        String action = (String) message.get("action");
                        if ("pong".equals(action)) {
                            String pongId = (String) message.get("pong");
                            if (lastPingIdSent != null && lastPingIdSent.equals(pongId)) {
                                lastPongTime = System.currentTimeMillis();
                                pongReceived = true;
                                log.debug("LBank WS SPOT received pong for pingId {}: {}", pongId, text);
                            } else {
                                log.warn("LBank WS SPOT received pong with unexpected pingId {}, expected {}", pongId, lastPingIdSent);
                            }
                            return;
                        }
                        if ("ping".equals(action)) {
                            String pingId = (String) message.get("ping");
                            webSocket.send(String.format("{\"action\":\"pong\",\"pong\":\"%s\"}", pingId));
                            log.debug("LBank WS SPOT received ping, sent pong: {}", pingId);
                            return;
                        }
                        if ("subscribe".equals(action) && Boolean.TRUE.equals(message.get("result"))) {
                            log.info("LBank subscription confirmed for SPOT: {}", message.get("pair"));
                            return;
                        }
                    }
                    if (message.containsKey("error")) {
                        log.error("LBank WebSocket error for SPOT (index: {}): {}", index, message.get("error"));
                        return;
                    }
                    if (!message.containsKey("type") || !"depth".equals(message.get("type")) ||
                            !message.containsKey("depth") || !message.containsKey("pair")) {
                        return;
                    }
                    String symbol = ((String) message.get("pair")).replace("_usdt", "").toUpperCase() + "USDT";
                    if (!symbols.contains(symbol)) {
                        log.warn("LBank received unexpected symbol {} for SPOT (index: {}), expected one of {}",
                                symbol, index, symbols);
                        return;
                    }
                    Map<String, Object> depth = (Map<String, Object>) message.get("depth");
                    String ts = (String) message.getOrDefault("TS", "1970-01-01T00:00:00.000");
                    long timestamp;
                    try {
                        timestamp = TS_FORMATTER.parse(ts, Instant::from).toEpochMilli();
                    } catch (DateTimeParseException e) {
                        log.warn("LBank failed to parse TS '{}', using current time: {}", ts, e.getMessage());
                        timestamp = System.currentTimeMillis();
                    }
                    boolean isFull = depth.containsKey("timestamp") && depth.get("timestamp") != null;
                    OrderBook orderBook = parseOrderBook(depth, symbol, timestamp, isFull);
                    if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                        log.debug("LBank order book for {} (type: SPOT, index: {}): empty bids and asks, skipping", symbol, index);
                        return;
                    }
                    log.info("LBank received order book for {} (type: SPOT, index: {}): {} bids, {} asks",
                            symbol, orderBook.getBids().size(), orderBook.getAsks().size(), index);
                    saveToRedis(orderBook);
                } catch (Exception e) {
                    log.error("LBank error processing WebSocket message for SPOT (index: {}): {}", index, e.getMessage());
                    log.debug("Raw message: {}", text);
                }
            }

            @Override
            public void onMessage(WebSocket webSocket, ByteString bytes) {
                try {
                    String text = decompressGzip(bytes);
                    onMessage(webSocket, text);
                } catch (Exception e) {
                    log.error("LBank error processing compressed WebSocket message for SPOT (index: {}): {}", index, e.getMessage());
                }
            }

            @Override
            public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                log.error("LBank WebSocket error for SPOT (index: {}): {}", index, t.getMessage(), t);
                webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(index);
                stopPingScheduler(type, index);
                reconnect(symbols, type, index);
            }

            @Override
            public void onClosing(WebSocket webSocket, int code, String reason) {
                log.warn("LBank WebSocket for SPOT (index: {}) closing, code: {}, reason: {}", index, code, reason);
                webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(index);
                stopPingScheduler(type, index);
                reconnect(symbols, type, index);
            }

            @Override
            public void onClosed(WebSocket webSocket, int code, String reason) {
                log.warn("LBank WebSocket for SPOT (index: {}) closed, code: {}, reason: {}", index, code, reason);
                stopPingScheduler(type, index);
            }

            private void stopPingScheduler(String type, int index) {
                Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                ScheduledFuture<?> future = schedules.remove(index);
                if (future != null) {
                    future.cancel(false);
                    pingScheduler.shutdown();
                    log.debug("LBank WS for SPOT (index: {}) ping scheduler stopped", index);
                }
            }
        };
        okHttpClient.newWebSocket(request, listener);
    }

    /**
     * Subscribes to a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT")
     * @param groupId Group identifier
     */
    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        if (!TYPE.equals(type)) {
            log.error("LBank supports only SPOT, received type: {}", type);
            return;
        }
        setupWebSocket(symbols, type, groupId);
    }

    /**
     * Unsubscribes from a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Instrument type ("SPOT")
     * @param groupId Group identifier
     */
    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        if (!TYPE.equals(type)) {
            log.error("LBank supports only SPOT, received type: {}", type);
            return;
        }
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                for (String symbol : symbols) {
                    String formattedSymbol = symbol.replace("USDT", "").toLowerCase() + "_usdt";
                    String unsubscribeMessage = String.format(
                            "{\"action\":\"unsubscribe\",\"subscribe\":\"depth\",\"depth\":\"%d\",\"pair\":\"%s\"}",
                            ORDERBOOK_DEPTH, formattedSymbol);
                    webSocket.send(unsubscribeMessage);
                    log.info("LBank unsubscribed from symbol {} (type: SPOT, group: {})", symbol, groupId);
                }
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("LBank failed to unsubscribe from symbols {} (type: SPOT, group: {}): {}", symbols, groupId, e.getMessage());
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
     * @param type    Instrument type ("SPOT")
     * @param index   Group index
     */
    private void reconnect(List<String> symbols, String type, int index) {
        log.info("LBank attempting to reconnect WebSocket for SPOT (index: {}) in 5 seconds...", index);
        try {
            Thread.sleep(5000);
            setupWebSocket(symbols, type, index);
        } catch (InterruptedException e) {
            log.error("LBank reconnect interrupted for SPOT (index: {}): {}", index, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Saves order book to Redis with key format ORDERBOOK_LBANK_SPOT_SYMBOL.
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
//            log.debug("LBank order book for {} (type: SPOT) saved to Redis with key {}", orderBook.getSymbol(), key);
        } catch (Exception e) {
            log.error("LBank failed to save order book for {} (type: SPOT): {}", orderBook.getSymbol(), e.getMessage());
        }
    }

    /**
     * Parses order book from WebSocket message.
     *
     * @param depth     Depth data
     * @param symbol    Trading pair symbol
     * @param timestamp Message timestamp
     * @param isFull    True for snapshot, false for delta
     * @return OrderBook object
     */
    private OrderBook parseOrderBook(Map<String, Object> depth, String symbol, long timestamp, boolean isFull) {
        String orderBookKey = symbol + "_" + TYPE;
        OrderBook orderBook;

        if (isFull) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(TYPE);
            orderBook.setLastUpdateId(timestamp);
            orderBook.setTimestamp(Calendar.getInstance());

            List<List<Object>> bidsData = (List<List<Object>>) depth.getOrDefault("bids", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .filter(bid -> bid.size() >= 2 && !String.valueOf(bid.get(1)).equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(String.valueOf(bid.get(0)), String.valueOf(bid.get(1))))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<List<Object>> asksData = (List<List<Object>>) depth.getOrDefault("asks", new ArrayList<>());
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
                orderBook.setType(TYPE);
                orderBook.setLastUpdateId(timestamp);
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(timestamp);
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

            List<List<Object>> bidsData = (List<List<Object>>) depth.getOrDefault("bids", new ArrayList<>());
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

            List<List<Object>> asksData = (List<List<Object>>) depth.getOrDefault("asks", new ArrayList<>());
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
     * @param symbol Trading pair symbol (e.g., "MATUSDT")
     * @param type   Instrument type ("SPOT")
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
            log.debug("LBank order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("LBank failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT);
    }
}