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
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

@Service
@RequiredArgsConstructor
@Slf4j
public class BingXOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private static final String EXCHANGE_NAME = "BINGX";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int SYMBOLS_PER_STREAM = 35;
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
        log.info("Initializing BingXOrderBookService");
        Map<String, List<String>> symbolsByType = new HashMap<>();
        symbolsByType.put(SPOT_TYPE, getAllSupportedTokens(SPOT_TYPE));
        symbolsByType.put(FUTURES_TYPE, getAllSupportedTokens(FUTURES_TYPE));

        symbolsByType.forEach((type, symbols) -> {
            if (symbols.isEmpty()) {
                log.warn("No {} symbols found for BingX", type);
                return;
            }
            List<List<String>> symbolGroups = new ArrayList<>();
            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
            }
            log.info("BingX {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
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
        });
    }

    @Override
    public List<String> getAllSupportedTokens(String type) {
        String endpoint = type.equals(SPOT_TYPE)
                ? "https://open-api.bingx.com/openApi/spot/v1/common/symbols"
                : "https://open-api.bingx.com/openApi/swap/v2/quote/contracts";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Unexpected code " + response);
            }
            String content = response.body() != null ? response.body().string() : "";
//            log.debug("BingX {} trading pairs response: {}", type, content);
            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
            List<String> tradingPairs;
            if (type.equals(SPOT_TYPE)) {
                Map<String, Object> data = (Map<String, Object>) responseData.get("data");
                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) data.get("symbols");
                tradingPairs = symbolsData.stream()
                        .filter(symbol -> symbol.get("status").equals(1))
                        .filter(symbol -> symbol.get("apiStateBuy") == Boolean.TRUE)
                        .filter(symbol -> symbol.get("apiStateSell") == Boolean.TRUE)
                        .map(symbol -> (String) symbol.get("symbol"))
                        .filter(symbol -> symbol.endsWith("-USDT"))
                        .map(symbol -> symbol.replace("-", "").toUpperCase())
                        .collect(Collectors.toList());
            } else {
                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) responseData.get("data");
                tradingPairs = symbolsData.stream()
                        .filter(symbol -> symbol.get("status").equals(1))
                        .filter(symbol -> "true".equals(symbol.get("apiStateOpen")))
                        .filter(symbol -> "true".equals(symbol.get("apiStateClose")))
                        .map(symbol -> (String) symbol.get("symbol"))
                        .filter(symbol -> symbol.endsWith("-USDT"))
                        .map(symbol -> symbol.replace("-", "").toUpperCase())
                        .collect(Collectors.toList());
            }
            log.info("BingX fetched {} {} trading pairs: {}", tradingPairs.size(), type, tradingPairs);
            return tradingPairs;
        } catch (Exception e) {
            log.error("Failed to load {} symbols for BingX: {}", type, e.getMessage());
            return new ArrayList<>();
        }
    }

    @Override
    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
        String wsUrl = type.equals(SPOT_TYPE)
                ? "wss://open-api-ws.bingx.com/market"
                : "wss://open-api-swap.bingx.com/swap-market";
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("BingX WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
                    String subscribeMessage = String.format("{\"id\":\"%s\",\"reqType\":\"sub\",\"dataType\":\"%s@depth10\"}",
                            UUID.randomUUID().toString(),
                            symbols.stream().map(symbol -> symbol.replace("USDT", "-USDT")).collect(Collectors.joining(",")));
                    webSocket.send(subscribeMessage);
                    log.debug("BingX sent subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
                        log.debug("BingX received string WebSocket message for group {} (type: {}): {}", groupId, type, text);
                        if (text.contains("ping")) {
                            try {
                                webSocket.send("Pong");
                                log.debug("BingX WS group {} (type: {}) received ping, sent pong", groupId, type);
                            } catch (Exception e) {
                                log.error("BingX WS group {} (type: {}) failed to send pong: {}", groupId, type, e.getMessage());
                            }
                            return;
                        }
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        // Игнорируем другие текстовые сообщения, так как данные приходят в GZIP формате
                    } catch (Exception e) {
                        log.error("BingX error processing string WebSocket message for group {} (type: {}): {}", groupId, type, text, e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = decompressGzip(bytes);
                        log.debug("BingX received WebSocket message for group {} (type: {}): {}", groupId, type, text);
                        if (text.contains("Ping")) {
                            log.debug("BingX WS group {} (type: {}) received ping {}, sent pong", groupId, type, text);
                            webSocket.send("Pong");
                            return;
                        }
                        if (text.contains("ping")) {
                            log.debug("BingX WS group {} (type: {}) received ping {}, sent pong", groupId, type, text);
                            webSocket.send("pong");
                            return;
                        }
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (!message.containsKey("dataType") || !message.containsKey("data")) {
                            log.debug("BingX received non-data message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        String dataType = (String) message.get("dataType");
                        if (!dataType.contains("depth")) {
                            log.debug("BingX received non-depth message for group {} (type: {}): {}", groupId, type, text);
                            return;
                        }

                        String symbol = dataType.split("@")[0].replace("-", "").toUpperCase();
                        if (!symbols.contains(symbol)) {
                            log.warn("BingX received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    symbol, groupId, type, symbols);
                            return;
                        }

                        Map<String, Object> data = (Map<String, Object>) message.get("data");
                        OrderBook orderBook = parseOrderBook(data, symbol, type, ((Number) data.getOrDefault("T", System.currentTimeMillis())).longValue());
                        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
                            log.debug("BingX order book for {} (type: {}, group {}): empty bids and asks", symbol, type, groupId);
                            return;
                        }
                        log.info("BingX received order book for {} (type: {}, group {}): {} bids, {} asks",
                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("BingX error processing WebSocket message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("BingX WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("BingX WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("BingX WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                }
            });
        } catch (Exception e) {
            log.error("BingX failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
            reconnect(symbols, type, groupId);
        }
        try {
            Thread.sleep(300);
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }
    }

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
        }
    }

    private void reconnect(List<String> symbols, String type, int groupId) {
        log.info("BingX attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            subscribeToSymbols(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("BingX reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
        }
    }

    private void saveToRedis(OrderBook orderBook) {
        try {
            String key = String.format("ORDERBOOK_%s_%s_%s",
                    EXCHANGE_NAME.toUpperCase(),
                    orderBook.getType(),
                    orderBook.getSymbol().replace("USDT", ""));
            redisTemplate.opsForValue().set(key, orderBook);
//            log.debug("BingX order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
        } catch (Exception e) {
//            log.error("BingX failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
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
                log.warn("BingX order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("BingX failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
        WebSocket webSocket = sockets.remove(groupId);
        if (webSocket != null) {
            try {
                String unsubscribeMessage = String.format("{\"id\":\"%s\",\"reqType\":\"unsub\",\"dataType\":\"%s@depth10\"}",
                        UUID.randomUUID().toString(),
                        symbols.stream().map(symbol -> symbol.replace("USDT", "-USDT")).collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("BingX unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
            } catch (Exception e) {
                log.error("BingX failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
            }
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT
//                , TokenType.FUTURES
        );
    }
}