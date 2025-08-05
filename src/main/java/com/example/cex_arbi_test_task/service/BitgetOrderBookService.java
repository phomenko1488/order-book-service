package com.example.cex_arbi_test_task.service;

import com.example.cex_arbi_test_task.model.OrderBook;
import com.example.cex_arbi_test_task.model.TokenType;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import okhttp3.*;
import org.springframework.context.annotation.Bean;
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
public class BitgetOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();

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

    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, Map<Integer, ScheduledFuture>> pingSchedules = new ConcurrentHashMap<>();
    private static final String EXCHANGE_NAME = "BITGET";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int SYMBOLS_PER_STREAM = 25;
    private static final int FUTURES_SYMBOLS_PER_STREAM = 1;
    private static final long PING_INTERVAL_SECONDS = 30;

    @Override
    public void init() {
        log.info("Initializing BitgetOrderBookService");
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put(SPOT_TYPE, getAllSupportedTokens("sp"));
        symbolsByType.put(FUTURES_TYPE, getAllSupportedTokens("mc"));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for Bitget", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            Integer symbolsPerStream = type.equals(SPOT_TYPE) ? SYMBOLS_PER_STREAM : FUTURES_SYMBOLS_PER_STREAM;
            for (int i = 0; i < symbols.size(); i += symbolsPerStream) {
                symbolGroups.add(symbols.subList(i, Math.min(i + symbolsPerStream, symbols.size())));
            }
            log.info("Bitget {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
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
            log.info("Bitget {} was successfully subscribed to all symbols", type);
        });
    }

    @Override
    public List<String> getAllSupportedTokens(String instType) {
        String endpoint = instType.equals("sp")
                ? "https://api.bitget.com/api/v2/spot/market/tickers"
                : "https://api.bitget.com/api/v2/mix/market/tickers?productType=USDT-FUTURES";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
//            log.debug("Bitget {} trading pairs response: {}", instType, content);
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            List<Map<String, String>> tickers = (List<Map<String, String>>) responseData.get("data");
            List<String> tradingPairs = tickers.stream()
                    .map(ticker -> ticker.get("symbol"))
                    .filter(symbol -> symbol.endsWith("USDT") || symbol.endsWith("USDT_UMCBL"))
                    .map(symbol -> symbol.replace("_UMCBL", "").toUpperCase())
                    .collect(Collectors.toList());
            log.info("Bitget fetched {} {} trading pairs: {}", tradingPairs.size(), instType, tradingPairs);
            return tradingPairs;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for Bitget: {}", instType, e.getMessage());
            return new ArrayList<>();
        }
    }

    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        String wsUrl = type.equals(SPOT_TYPE)
                ? "wss://ws.bitget.com/spot/v1/stream"
                : "wss://ws.bitget.com/mix/v1/stream";
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = new ScheduledThreadPoolExecutor(1);

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("Bitget WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
                    String subscribeMessage = String.format("{\"op\":\"subscribe\",\"args\":[%s]}",
                            symbols.stream()
                                    .map(symbol -> String.format("{\"instType\":\"%s\",\"channel\":\"books\",\"instId\":\"%s\"}",
                                            type.equals(SPOT_TYPE) ? "sp" : "mc", symbol))
                                    .collect(Collectors.joining(",")));
                    webSocket.send(subscribeMessage);
                    log.debug("Bitget sent subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Запуск периодической отправки пинг-сообщений
                    ScheduledFuture<?> pingFuture = pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            webSocket.send("ping");
                            log.debug("Bitget WS group {} (type: {}) sent ping", groupId, type);
                        } catch (Exception e) {
                            log.error("Bitget WS group {} (type: {}) failed to send ping: {}", groupId, type, e.getMessage());
                        }
                    }, PING_INTERVAL_SECONDS, PING_INTERVAL_SECONDS, TimeUnit.SECONDS);
                    pingSchedules.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, pingFuture);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
//                        log.debug("Bitget received WebSocket message for group {} (type: {}): {}", groupId, type, text);
                        if (text.contains("pong")) {
                            log.debug("Bitget WS group {} (type: {}) received JSON pong: {}", groupId, type, text);
                            return;
                        }

                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        // Обработка пинг-сообщения от сервера
                        if (text.contains("ping")) {
                            try {
                                webSocket.send("pong");
                                log.debug("Bitget WS group {} (type: {}) received ping, sent pong", groupId, type);
                            } catch (Exception e) {
                                log.error("Bitget WS group {} (type: {}) failed to send pong: {}", groupId, type, e.getMessage());
                            }
                            return;
                        }

                        if (!message.containsKey("action") || !message.containsKey("data")) {
//                            log.debug("Bitget received non-data message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        String action = (String) message.get("action");
                        if (!"snapshot".equals(action) && !"update".equals(action)) {
//                            log.debug("Bitget received non-orderbook message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        Map<String, String> arg = (Map<String, String>) message.get("arg");
                        String channel = arg.get("channel");
                        if (!"books".equals(channel)) {
//                            log.debug("Bitget received non-books channel message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        String symbol = arg.get("instId").replace("_UMCBL", "").toUpperCase();
                        if (!symbols.contains(symbol)) {
//                            log.warn("Bitget received unexpected symbol {} for group {} (type: {}), expected one of {}",
//                                    symbol, groupId, type, symbols);
                            return;
                        }

                        List<Map<String, Object>> dataList = (List<Map<String, Object>>) message.get("data");
                        if (dataList.isEmpty()) {
//                            log.debug("Bitget received empty data for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }
                        Map<String, Object> data = dataList.get(0);
                        OrderBook orderBook = parseOrderBook(data, symbol, type, Long.parseLong((String) data.getOrDefault("ts", System.currentTimeMillis())));
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
//                            log.debug("Bitget order book for {} (type: {}, group {}): empty bids and asks", symbol, type, groupId);
                            return;
                        }
//                        log.info("Bitget received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("Bitget error processing WebSocket message for group {} (type: {}): {}", groupId, type, text, e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("Bitget WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("Bitget WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    stopPingScheduler(type, groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("Bitget WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                    stopPingScheduler(type, groupId);
                }

                private void stopPingScheduler(String type, int groupId) {
                    Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
                    ScheduledFuture<?> future = schedules.remove(groupId);
                    if (future != null) {
                        future.cancel(false);
                        log.debug("Bitget WS group {} (type: {}) ping scheduler stopped", groupId, type);
                    }
                }
            });
        } catch (Exception e) {
            log.error("Bitget failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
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
                                .map(symbol -> String.format("{\"instType\":\"%s\",\"channel\":\"books\",\"instId\":\"%s\"}",
                                        type.equals(SPOT_TYPE) ? "sp" : "mc", symbol))
                                .collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("Bitget unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
            } catch (Exception e) {
                log.error("Bitget failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
            // Остановка планировщика пингов
            Map<Integer, ScheduledFuture> schedules = pingSchedules.getOrDefault(type, new ConcurrentHashMap<>());
            ScheduledFuture<?> future = schedules.remove(groupId);
            if (future != null) {
                future.cancel(false);
                log.debug("Bitget WS group {} (type: {}) ping scheduler stopped", groupId, type);
            }
        }
    }

    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("Bitget attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            subscribeToSymbols(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("Bitget reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
        }
    }

    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", ""));
            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("Bitget order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
        } catch (Exception e) {
            log.error("Bitget failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, long timestamp) {
        OrderBook orderBook = new OrderBook();
        orderBook.setExchange(EXCHANGE_NAME);
        orderBook.setSymbol(symbol);
        orderBook.setType(type);
        orderBook.setLastUpdateId(timestamp);
        orderBook.setTimestamp(Calendar.getInstance());

        List<List<String>> bidsData = (List<List<String>>) data.getOrDefault("bids", new ArrayList<>());
        List<OrderBook.OrderBookEntry> bids = bidsData.stream()
                .filter(bid -> bid.size() >= 2 && !bid.get(1).equals("0"))
                .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
                .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                .limit(10)
                .collect(Collectors.toList());
        orderBook.setBids(bids);

        List<List<String>> asksData = (List<List<String>>) data.getOrDefault("asks", new ArrayList<>());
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
            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
            Object obj = redisTemplate.opsForValue().get(key);
            if (obj instanceof OrderBook) {
                return (OrderBook) obj;
            } else {
                log.warn("Bitget order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("Bitget failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}