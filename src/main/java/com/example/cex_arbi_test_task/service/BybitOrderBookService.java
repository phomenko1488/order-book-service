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
public class BybitOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final String EXCHANGE_NAME = "BYBIT";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int SYMBOLS_PER_STREAM = 10;
    private static final int ORDERBOOK_DEPTH = 10;
    private static final long PING_INTERVAL_SECONDS = 20; // Как указано в документации Bybit
    private static final long PONG_TIMEOUT_SECONDS = 30; // Таймаут ожидания ответа от сервера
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
    @Override
    public void init() {
        log.info("Initializing BybitOrderBookService");
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put(SPOT_TYPE, getAllSupportedTokens("spot"));
        symbolsByType.put(FUTURES_TYPE, getAllSupportedTokens("linear"));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for Bybit", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("Bybit {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));

            activeSymbolsByType.put(type, symbols);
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
    public List<String> getAllSupportedTokens(String category) {
        String endpoint = String.format("https://api.bybit.com/v5/market/tickers?category=%s", category);
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
//            log.debug("Bybit {} trading pairs response: {}", category, content);
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            List<Map<String, String>> tickers = (List<Map<String, String>>) ((Map) responseData.get("result")).get("list");
            List<String> tradingPairs = tickers.stream()
                    .map(ticker -> ticker.get("symbol"))
                    .filter(symbol -> symbol.endsWith("USDT"))
                    .map(String::toUpperCase)
                    .collect(Collectors.toList());
            log.info("Bybit fetched {} {} trading pairs: {}", tradingPairs.size(), category, tradingPairs);
            return tradingPairs;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for Bybit: {}", category, e.getMessage());
            return new ArrayList<>();
        }
    }

    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        String wsUrl = type.equals(SPOT_TYPE)
                ? "wss://stream.bybit.com/v5/public/spot"
                : "wss://stream.bybit.com/v5/public/linear";
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = new ScheduledThreadPoolExecutor(1);
                private long lastPongTime = System.currentTimeMillis();
                private boolean pongReceived = true; // Флаг для отслеживания получения pong

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("Bybit WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
                    String subscribeMessage = String.format("{\"op\":\"subscribe\",\"args\":[%s]}",
                            symbols.stream()
                                    .map(symbol -> String.format("\"orderbook.50.%s\"", symbol))
                                    .collect(Collectors.joining(",")));
                    webSocket.send(subscribeMessage);
                    log.debug("Bybit sent subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Запуск периодической отправки JSON-пинг сообщений
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            long currentTime = System.currentTimeMillis();
                            if (currentTime - lastPongTime >= PONG_TIMEOUT_SECONDS * 1000 && !pongReceived) {
                                log.warn("Bybit WS group {} (type: {}) did not receive pong, initiating reconnect", groupId, type);
                                webSocket.close(1000, "No pong received");
                                return;
                            }
                            webSocket.send("{\"op\":\"ping\"}");
                            pongReceived = false;
                            log.debug("Bybit WS group {} (type: {}) sent JSON ping", groupId, type);
                        } catch (Exception e) {
                            log.error("Bybit WS group {} (type: {}) failed to send JSON ping: {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("Bybit WS group {} (type: {}) received JSON : {}", groupId, type, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        // Обработка JSON-пинга
                        if (text.contains("pong")) {
                            lastPongTime = System.currentTimeMillis();
                            pongReceived = true;
                            log.debug("Bybit WS group {} (type: {}) received JSON pong: {}", groupId, type, text);
                            return;
                        }

                        if (!message.containsKey("topic") || !message.containsKey("data")) {
                            log.debug("Bybit received non-data message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        String topic = (String) message.get("topic");
                        if (!topic.startsWith("orderbook.50.")) {
                            log.debug("Bybit received irrelevant topic {} for group {} (type: {}): {}", topic, groupId, type, text);
                            return;
                        }

                        String symbol = topic.replace("orderbook.50.", "").toUpperCase();
                        if (!symbols.contains(symbol)) {
                            log.warn("Bybit received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    symbol, groupId, type, symbols);
                            return;
                        }

                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        String messageType = (String) message.get("type");
                        Integer updateId = ((Number) data.getOrDefault("u", 0)).intValue();
                        OrderBook orderBook = parseOrderBook(data, symbol, type, messageType, updateId);
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("Bybit order book for {} (type: {}, group {}): empty bids and asks", symbol, type, groupId);
                            return;
                        }
//                        log.info("Bybit received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("Bybit error processing WebSocket message for group {} (type: {}): {}", groupId, type, text, e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("Bybit WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("Bybit WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("Bybit WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        log.debug("Bybit WS group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            });
        } catch (Exception e) {
            log.error("Bybit failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
            reconnect(symbols, type, groupId);
        }
    }

    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage = String.format("{\"op\":\"unsubscribe\",\"args\":[%s]}",
                        symbols.stream()
                                .map(symbol -> String.format("\"orderbook.50.%s\"", symbol))
                                .collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("Bybit unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("Bybit failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("Bybit attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            subscribeToSymbols(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("Bybit reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
        }
    }

    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", ""));
            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("Bybit order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
        } catch (Exception e) {
            log.error("Bybit failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, String messageType, int updateId) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if ("snapshot".equals(messageType) || updateId == 1) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(((Number) data.getOrDefault("ts", System.currentTimeMillis())).longValue());
            orderBook.setTimestamp(Calendar.getInstance());

            List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("b", new ArrayList<>());
            List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                    .filter(bid -> bid.size() >= 2 && !bid.get(1).equals("0"))
                    .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                    .limit(ORDERBOOK_DEPTH)
                    .collect(Collectors.toList());
            orderBook.setBids(bids);

            List<List<String>> asksData = (List<List<String>>) data.getOrDefault("a", new ArrayList<>());
            List<OrderBook.OrderBookEntry> asks = asksData.stream()
                    .filter(ask -> ask.size() >= 2 && !ask.get(1).equals("0"))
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
                orderBook.setLastUpdateId(((Number) data.getOrDefault("ts", System.currentTimeMillis())).longValue());
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(((Number) data.getOrDefault("ts", System.currentTimeMillis())).longValue());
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

            List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("b", new ArrayList<>());
            for (List<String> bid : bidsData) {
                if (bid.size() < 2) continue;
                String price = bid.get(0);
                String size = bid.get(1);
                if (size.equals("0")) {
                    bidMap.remove(price);
                } else {
                    bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                }
            }

            List<List<String>> asksData = (List<List<String>>) data.getOrDefault("a", new ArrayList<>());
            for (List<String> ask : asksData) {
                if (ask.size() < 2) continue;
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

    @Override
    public OrderBook getOrderBookFromRedis(String symbol, String type) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
            Object obj = redisTemplate.opsForValue().get(key);
            if (obj instanceof OrderBook) {
                return (OrderBook) obj;
            } else {
                log.warn("Bybit order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("Bybit failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}