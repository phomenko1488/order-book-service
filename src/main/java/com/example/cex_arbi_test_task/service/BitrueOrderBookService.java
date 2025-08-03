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
import java.io.IOException;
import java.math.BigDecimal;
import java.util.*;
import java.util.concurrent.*;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

/**
 * Service for fetching spot and futures order books from Bitrue using WebSocket, based on Spot and Futures API documentation.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class BitrueOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient;
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, BigDecimal> futuresMultipliers = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 25;
    private static final String EXCHANGE_NAME = "BITRUE";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 15; // N < 20 секунд
    private static final long PONG_TIMEOUT_SECONDS = 15; // Таймаут ожидания "pong"

    /**
     * Initializes the service by fetching spot and futures trading pairs and starting WebSocket connections.
     */
    public void init() {
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put("SPOT", getAllSupportedTokens("SPOT"));
//        symbolsByType.put("FUTURES", getAllSupportedTokens("FUTURES"));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for Bitrue", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("Bitrue {}: Created {} symbol groups, first symbol: {}, total symbols: {}", type, symbolGroups.size(),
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
     * Fetches active USDT trading pairs for the specified type (SPOT or FUTURES).
     *
     * @param instType Type of instrument ("SPOT" or "FUTURES")
     * @return List of trading pair symbols
     */
    @Override
    public List<String> getAllSupportedTokens(String instType) {
        String endpoint = instType.equals("SPOT")
                ? "https://openapi.bitrue.com/api/v1/exchangeInfo"
                : "https://fapi.bitrue.com/fapi/v1/contracts";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                if (response.code() == 429) {
                    log.warn("Bitrue {} HTTP 429, retrying after 100ms", instType);
                    Thread.sleep(100);
                    return getAllSupportedTokens(instType);
                }
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
            log.info("Bitrue {} trading pairs response: {} symbols", instType, content.length());
            List<String> tradingPairs;
            if (instType.equals("SPOT")) {
                Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
                List<Map<String, Object>> symbols = (List<Map<String, Object>>) responseData.getOrDefault("symbols", new ArrayList<>());
                tradingPairs = symbols.stream()
                        .filter(symbol -> "usdt".equalsIgnoreCase((String) symbol.get("quoteAsset")) && "TRADING".equals(symbol.get("status")))
                        .map(symbol -> (String) symbol.get("symbol"))
                        .collect(Collectors.toList());
            } else {
                List<Map<String, Object>> symbols = objectMapper.readValue(content, List.class);
                tradingPairs = symbols.stream()
                        .filter(symbol -> symbol.get("symbol") != null && ((String) symbol.get("symbol")).endsWith("-USDT")
                                && Integer.valueOf(1).equals(symbol.get("status")))
                        .map(symbol -> {
                            String rawSymbol = (String) symbol.get("symbol");
                            String normalizedSymbol = rawSymbol.replace("E-", "").replace("-USDT", "");
                            futuresMultipliers.put(normalizedSymbol, new BigDecimal(String.valueOf(symbol.get("multiplier"))));
                            return normalizedSymbol;
                        })
                        .collect(Collectors.toList());
            }
            log.info("Bitrue fetched {} {} trading pairs: {}", tradingPairs.size(), instType, tradingPairs);
            return tradingPairs;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for Bitrue: {}", instType, e.getMessage());
            return new ArrayList<>();
        }
    }

    /**
     * Sets up a WebSocket connection for the given symbols and market type.
     *
     * @param symbols   List of trading pair symbols
     * @param type      Market type (SPOT or FUTURES)
     * @param groupId   Group identifier
     */
    private void setupWebSocket(List<String> symbols, String type, int groupId) {
        if (!SPOT_TYPE.equals(type) && !FUTURES_TYPE.equals(type)) {
            log.error("Bitrue supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        String wsUrl = type.equals("SPOT")
                ? "wss://ws.bitrue.com/market/ws"
                : "wss://fmarket-ws.bitrue.com/kline-api/ws";
        String wsKey = type + "_" + groupId;
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocketListener listener = new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = new ScheduledThreadPoolExecutor(1);
                private long lastMessageTime = System.currentTimeMillis();
                private boolean pongReceived = true; // Флаг для отслеживания получения pong

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("Bitrue WebSocket for group {} (type: {}, symbols: {}) connected", groupId, type, symbols);
                    for (String symbol : symbols) {
                        String formattedSymbol = type.equals(FUTURES_TYPE) ? "e-" + symbol.toLowerCase() + "-usdt" : symbol.toLowerCase();
                        String channel = type.equals(FUTURES_TYPE) ? "market_e-" + symbol.toLowerCase() + "-usdt_depth_step0"
                                : "market_" + symbol.toLowerCase() + "_simple_depth_step0";
                        String subscribeMessage = String.format(
                                "{\"event\":\"sub\",\"params\":{\"cb_id\":\"%s\",\"channel\":\"%s\"}}",
                                formattedSymbol, channel);
                        webSocket.send(subscribeMessage);
                        log.debug("Bitrue sent subscribe message for group {} (type: {}, symbol: {}): {}", groupId, type, symbol, subscribeMessage);
                    }
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Запуск периодической отправки пинг-сообщений
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        long currentTime = System.currentTimeMillis();
                        if (currentTime - lastMessageTime >= PING_INTERVAL_SECONDS * 1000) {
                            try {
                                if (!pongReceived) {
                                    log.warn("Bitrue WS group {} (type: {}) did not receive pong, initiating reconnect", groupId, type);
                                    webSocket.close(1000, "No pong received");
                                    return;
                                }
                                webSocket.send("ping");
                                pongReceived = false;
                                log.debug("Bitrue WS group {} (type: {}) sent text ping", groupId, type);
                            } catch (Exception e) {
                                log.error("Bitrue WS group {} (type: {}) failed to send text ping: {}", groupId, type, e.getMessage());
                            }
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
                        lastMessageTime = System.currentTimeMillis();
                        // Обработка текстового pong
                        if ("pong".equals(text)) {
                            pongReceived = true;
                            log.debug("Bitrue WS group {} (type: {}) received text pong", groupId, type);
                            return;
                        }
                        // Обработка JSON-сообщений
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        String event = (String) message.get("event");
                        if ("ping".equals(event)) {
                            webSocket.send("{\"event\":\"pong\"}");
                            log.debug("Bitrue WS group {} (type: {}) received JSON ping, sent JSON pong", groupId, type);
                            return;
                        }
                        if ("sub".equals(event)) {
                            Map<String, Object> params = (Map<String, Object>) message.get("params");
                            String cbId = (String) params.get("cb_id");
                            log.info("Bitrue subscription confirmed for group {} (type: {}): {}", groupId, type, cbId.toUpperCase());
                            return;
                        }
                        // Non-heartbeat messages are handled in onMessage(ByteString)
                    } catch (Exception e) {
                        log.error("Bitrue error processing WebSocket text message for group {} (type: {}): {}", groupId, type, e.getMessage());
                        log.debug("Raw message: {}", text);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        lastMessageTime = System.currentTimeMillis();
                        String decompressed = decompressGzip(bytes.toByteArray());
//                        log.debug("Bitrue received WebSocket decompressed message for group {} (type: {}): {}", groupId, type, decompressed);
                        Map<String, Object> message = objectMapper.readValue(decompressed, Map.class);
                        String channel = (String) message.get("channel");
                        if (channel == null || !channel.startsWith("market_") ||
                                !(channel.endsWith("_simple_depth_step0") || channel.endsWith("_depth_step0"))) {
                            return;
                        }
                        String symbol = channel.replace("market_", "")
                                .replace(type.equals(FUTURES_TYPE) ? "_depth_step0" : "_simple_depth_step0", "")
                                .replace("e-", "").replace("-usdt", "")
                                .toUpperCase();
                        if (!symbols.contains(symbol)) {
                            log.warn("Bitrue received unexpected symbol {} for group {} (type: {}), expected: {}", symbol, groupId, type, symbols);
                            return;
                        }
                        Map<String, Object> tick = (Map<String, Object>) message.get("tick");
                        if (tick == null) {
                            return;
                        }
                        long timestamp = ((Number) tick.getOrDefault("ts", System.currentTimeMillis())).longValue();
                        boolean isSnapshot = true; // Bitrue не различает snapshot/delta, считаем все snapshot
                        OrderBook orderBook = parseOrderBook(tick, symbol, timestamp, type, isSnapshot);
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("Bitrue order book for {} (type: {}, group: {}): empty bids and asks, skipping", symbol, type, groupId);
                            return;
                        }
//                        log.info("Bitrue received order book for {} (type: {}, group: {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("Bitrue error processing WebSocket message for group {} (type: {}): {}", groupId, type, e.getMessage());
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("Bitrue WebSocket error for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("Bitrue WebSocket for group {} (type: {}, symbols: {}) closing, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("Bitrue WebSocket for group {} (type: {}, symbols: {}) closed, code: {}, reason: {}", groupId, type, symbols, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        log.debug("Bitrue WS group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            };
            okHttpClient.newWebSocket(request, listener);
        } catch (Exception e) {
            log.error("Bitrue failed to start WebSocket for group {} (type: {}, symbols: {}): {}", groupId, type, symbols, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    /**
     * Decompresses Gzip-compressed WebSocket message.
     *
     * @param bytes Compressed byte array
     * @return Decompressed string
     * @throws IOException If decompression fails
     */
    private String decompressGzip(byte[] bytes) throws IOException {
        try (GZIPInputStream gzipInputStream = new GZIPInputStream(new ByteArrayInputStream(bytes))) {
            return new String(gzipInputStream.readAllBytes(), "UTF-8");
        } catch (IOException e) {
            log.warn("Bitrue GZIP decompression failed, trying raw string: {}", e.getMessage());
            return new String(bytes, "UTF-8"); // Fallback для несжатых данных
        }
    }

    /**
     * Reconnects WebSocket in case of failure.
     *
     * @param symbols List of trading pair symbols
     * @param type    Market type (SPOT or FUTURES)
     * @param groupId Group identifier
     */
    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("Bitrue attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            setupWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("Bitrue reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Saves order book to Redis with key format ORDERBOOK_BITRUE_TYPE_SYMBOL.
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
//            log.debug("Bitrue order book for {} (type: {}) saved to Redis with key {}", orderBook.getSymbol(), orderBook.getType(), key);
        } catch (Exception e) {
            log.error("Bitrue failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Parses order book from WebSocket message.
     *
     * @param tick      Tick data
     * @param symbol    Trading pair symbol
     * @param timestamp Message timestamp
     * @param type      Market type (SPOT or FUTURES)
     * @param isSnapshot True for snapshot, false for delta
     * @return OrderBook object
     */
    private OrderBook parseOrderBook(Map<String, Object> tick, String symbol, long timestamp, String type, boolean isSnapshot) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isSnapshot) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(timestamp);
            orderBook.setTimestamp(Calendar.getInstance());
            BigDecimal multiplier = type.equals(FUTURES_TYPE) ? futuresMultipliers.getOrDefault(symbol, BigDecimal.ONE) : BigDecimal.ONE;
            String bidsKey = "buys";
            List<List<Object>> bidsData = (List<List<Object>>) tick.getOrDefault(bidsKey, new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .filter(bid -> bid.size() >= 2 && !String.valueOf(bid.get(1)).equals("0"))
                    .map(bid -> {
                        String price = String.valueOf(bid.get(0));
                        BigDecimal quantity = new BigDecimal(String.valueOf(bid.get(1))).multiply(multiplier);
                        return new OrderBook.OrderBookEntry(price, quantity.toPlainString());
                    })
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<List<Object>> asksData = (List<List<Object>>) tick.getOrDefault("asks", new ArrayList<>());
            List<OrderBook.OrderBookEntry> asks = asksData.stream()
                    .filter(ask -> ask.size() >= 2 && !String.valueOf(ask.get(1)).equals("0"))
                    .map(ask -> {
                        String price = String.valueOf(ask.get(0));
                        BigDecimal quantity = new BigDecimal(String.valueOf(ask.get(1))).multiply(multiplier);
                        return new OrderBook.OrderBookEntry(price, quantity.toPlainString());
                    })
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
                orderBook.setLastUpdateId(timestamp);
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(timestamp);
                orderBook.setTimestamp(Calendar.getInstance());
            }

            BigDecimal multiplier = type.equals(FUTURES_TYPE) ? futuresMultipliers.getOrDefault(symbol, BigDecimal.ONE) : BigDecimal.ONE;
            Map<String, OrderBook.OrderBookEntry> bidMap = orderBook.getBids() != null
                    ? orderBook.getBids().stream()
                    .collect(Collectors.toMap(OrderBook.OrderBookEntry::getPrice, entry -> entry, (e1, e2) -> e1))
                    : new HashMap<>();
            Map<String, OrderBook.OrderBookEntry> askMap = orderBook.getAsks() != null
                    ? orderBook.getAsks().stream()
                    .collect(Collectors.toMap(OrderBook.OrderBookEntry::getPrice, entry -> entry, (e1, e2) -> e1))
                    : new HashMap<>();

            String bidsKey = "buys";
            List<List<Object>> bidsData = (List<List<Object>>) tick.getOrDefault(bidsKey, new ArrayList<>());
            for (Object bidObj : bidsData) {
                List<Object> bid = (List<Object>) bidObj;
                if (bid.size() < 2) continue;
                String price = String.valueOf(bid.get(0));
                String size = new BigDecimal(String.valueOf(bid.get(1))).multiply(multiplier).toPlainString();
                if (size.equals("0")) {
                    bidMap.remove(price);
                } else {
                    bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                }
            }

            List<List<Object>> asksData = (List<List<Object>>) tick.getOrDefault("asks", new ArrayList<>());
            for (Object askObj : asksData) {
                List<Object> ask = (List<Object>) askObj;
                if (ask.size() < 2) continue;
                String price = String.valueOf(ask.get(0));
                String size = new BigDecimal(String.valueOf(ask.get(1))).multiply(multiplier).toPlainString();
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
            log.debug("Bitrue order book for {} (type: {}) not found in Redis", symbol, type);
            return null;
        } catch (Exception e) {
            log.error("Bitrue failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    /**
     * Subscribes to a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Market type (SPOT or FUTURES)
     * @param groupId Group identifier
     */
    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        if (!SPOT_TYPE.equals(type) && !FUTURES_TYPE.equals(type)) {
            log.error("Bitrue supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        setupWebSocket(symbols, type, groupId);
    }

    /**
     * Unsubscribes from a group of symbols.
     *
     * @param symbols List of trading pair symbols
     * @param type    Market type (SPOT or FUTURES)
     * @param groupId Group identifier
     */
    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        if (!SPOT_TYPE.equals(type) && !FUTURES_TYPE.equals(type)) {
            log.error("Bitrue supports only SPOT or FUTURES, received type: {}", type);
            return;
        }
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                for (String symbol : symbols) {
                    String formattedSymbol = type.equals(FUTURES_TYPE) ? "e-" + symbol.toLowerCase() + "-usdt" : symbol.toLowerCase();
                    String channel = type.equals(FUTURES_TYPE) ? "market_e-" + symbol.toLowerCase() + "-usdt_depth_step0"
                            : "market_" + symbol.toLowerCase() + "_simple_depth_step0";
                    String unsubscribeMessage = String.format(
                            "{\"event\":\"unsub\",\"params\":{\"cb_id\":\"%s\",\"channel\":\"%s\"}}",
                            formattedSymbol, channel);
                    webSocket.send(unsubscribeMessage);
                    log.debug("Bitrue sent unsubscribe message for group {} (type: {}, symbol: {}): {}", groupId, type, symbol, unsubscribeMessage);
                }
                log.info("Bitrue unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                webSocket.close(1000, "Unsubscribed from symbols");
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("Bitrue failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT);
    }
}