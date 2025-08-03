//package com.example.cex_arbi_test_task.service;
//
//import com.example.cex_arbi_test_task.model.OrderBook;
//import com.example.cex_arbi_test_task.model.TokenType;
//import com.fasterxml.jackson.databind.ObjectMapper;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.log4j.Log4j2;
//import okhttp3.*;
//import okio.ByteString;
//import org.springframework.data.redis.core.RedisTemplate;
//import org.springframework.stereotype.Service;
//
//import java.io.ByteArrayInputStream;
//import java.io.ByteArrayOutputStream;
//import java.io.IOException;
//import java.util.*;
//import java.util.concurrent.ConcurrentHashMap;
//import java.util.stream.Collectors;
//import java.util.zip.GZIPInputStream;
//
//@Service
//@RequiredArgsConstructor
//@Log4j2
//public class BitMartOrderBookService implements ExchangeOrderBookService {
//    private final RedisTemplate<String, Object> redisTemplate;
//    private final ObjectMapper objectMapper = new ObjectMapper();
//    private final OkHttpClient okHttpClient;
//    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
//    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
//    private static final String EXCHANGE_NAME = "BITMART";
//    private static final String SPOT_TYPE = "SPOT";
//    private static final String FUTURES_TYPE = "FUTURES";
//    private static final int SYMBOLS_PER_STREAM = 100;
//
//    @Override
//    public void init() {
//        log.info("Initializing BitMartOrderBookService");
//        Map<String, List<String>> symbolsByType = new HashMap<>();
//        symbolsByType.put(SPOT_TYPE, getAllSupportedTokens(SPOT_TYPE));
//        symbolsByType.put(FUTURES_TYPE, getAllSupportedTokens(FUTURES_TYPE));
//
//        symbolsByType.forEach((type, symbols) -> {
//            if (symbols.isEmpty()) {
//                log.warn("No {} symbols found for BitMart", type);
//                return;
//            }
//            List<List<String>> symbolGroups = new ArrayList<>();
//            for (int i = 0; i < symbols.size(); i += SYMBOLS_PER_STREAM) {
//                symbolGroups.add(symbols.subList(i, Math.min(i + SYMBOLS_PER_STREAM, symbols.size())));
//            }
//            log.info("BitMart {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
//                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));
//
//            for (int i = 0; i < symbolGroups.size(); i++) {
//                int groupId = i;
//                subscribeToSymbols(symbolGroups.get(groupId), type, groupId);
//                try {
//                    Thread.sleep(300);
//                } catch (InterruptedException e) {
//                    throw new RuntimeException(e);
//                }
//            }
//        });
//    }
//
//    @Override
//    public List<String> getAllSupportedTokens(String instType) {
//        String endpoint = instType.equals(SPOT_TYPE)
//                ? "https://api-cloud.bitmart.com/spot/quotation/v3/tickers"
//                : "https://api-cloud-v2.bitmart.com/contract/public/details";
//        Request request = new Request.Builder().url(endpoint).build();
//        try (Response response = okHttpClient.newCall(request).execute()) {
//            if (!response.isSuccessful()) {
//                throw new IOException("Unexpected code " + response);
//            }
//            String content = response.body() != null ? response.body().string() : "";
////            log.debug("BitMart {} trading pairs response: {}", instType, content);
//            Map<String, Object> responseData = objectMapper.readValue(content, Map.class);
//            List<String> tradingPairs;
//            if (instType.equals(SPOT_TYPE)) {
//                List<List<String>> symbolsData = (List<List<String>>) responseData.get("data");
//                tradingPairs = symbolsData.stream()
//                        .map(symbol -> symbol.get(0))
//                        .filter(symbol -> symbol.endsWith("_USDT"))
//                        .map(symbol -> symbol.replaceAll("[_$]", "").toUpperCase())
//                        .collect(Collectors.toList());
//            } else {
//                Map<String, Object> data = (Map<String, Object>) responseData.get("data");
//                List<Map<String, Object>> symbolsData = (List<Map<String, Object>>) data.get("symbols");
//                tradingPairs = symbolsData.stream()
//                        .filter(symbol -> "USDT".equals(symbol.get("quote_currency")) && "Trading".equals(symbol.get("status")))
//                        .map(symbol -> (String) symbol.get("symbol"))
//                        .map(symbol -> symbol.toUpperCase())
//                        .collect(Collectors.toList());
//            }
//            log.info("BitMart fetched {} {} trading pairs: {}", tradingPairs.size(), instType, tradingPairs);
//            return tradingPairs;
//        } catch (Exception e) {
//            log.error("Failed to load {} symbols for BitMart: {}", instType, e.getMessage());
//            return new ArrayList<>();
//        }
//    }
//
//    @Override
//    public void subscribeToSymbols(List<String> symbols, String type, int groupId) {
//        String wsUrl = type.equals(SPOT_TYPE)
//                ? "wss://ws-manager-compress.bitmart.com/api?protocol=1.1"
//                : "wss://openapi-ws-v2.bitmart.com/api?protocol=1.1";
//        try {
//            Request request = new Request.Builder().url(wsUrl).build();
//            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
//                @Override
//                public void onOpen(WebSocket webSocket, Response response) {
//                    log.info("BitMart WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
//                    String subscribeMessage = type.equals(SPOT_TYPE)
//                            ? String.format("{\"op\": \"subscribe\", \"args\": [\"spot/depth5:%s\"]}", symbols.get(0).replace("USDT", "_USDT"))
//                            : String.format("{\"action\": \"subscribe\", \"args\": [\"futures/depth20:%s\"]}", symbols.get(0));
//                    webSocket.send(subscribeMessage);
//                    log.debug("BitMart sent subscribe message for group {} (type: {}): {}", groupId, type, subscribeMessage);
//                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);
//                }
//
//                @Override
//                public void onMessage(WebSocket webSocket, String text) {
//                    try {
////                        log.debug("BitMart received WebSocket text message for group {} (type: {}): {}", groupId, type, text);
//                        processMessage(text, symbols, type, groupId);
//                    } catch (Exception e) {
//                        log.error("BitMart error processing WebSocket text message for group {} (type: {}): {}", groupId, type, text, e);
//                    }
//                }
//
//                @Override
//                public void onMessage(WebSocket webSocket, ByteString bytes) {
//                    try {
//                        String text = decompressGzip(bytes);
////                        log.debug("BitMart received WebSocket byte message for group {} (type: {}): {}", groupId, type, text);
//                        processMessage(text, symbols, type, groupId);
//                    } catch (Exception e) {
//                        log.error("BitMart error processing WebSocket byte message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
//                    }
//                }
//
//                @Override
//                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
//                    log.error("BitMart WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
//                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
//                    reconnect(symbols, type, groupId);
//                }
//
//                @Override
//                public void onClosing(WebSocket webSocket, int code, String reason) {
//                    log.warn("BitMart WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
//                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
//                    reconnect(symbols, type, groupId);
//                }
//
//                @Override
//                public void onClosed(WebSocket webSocket, int code, String reason) {
//                    log.warn("BitMart WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
//                }
//            });
//        } catch (Exception e) {
//            log.error("BitMart failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
//            reconnect(symbols, type, groupId);
//        }
//    }
//
//    private void processMessage(String text, List<String> symbols, String type, int groupId) throws IOException {
//        Map<String, Object> message = objectMapper.readValue(text, Map.class);
//
//        // Обработка пинг-сообщения от сервера
//        if (message.containsKey("ping")) {
//            try {
//                String timestamp = message.get("ping").toString();
//                String pongMessage = "{\"pong\":" + timestamp + "}";
//                webSockets.getOrDefault(type, new ConcurrentHashMap<>()).get(groupId).send(pongMessage);
//                log.debug("BitMart WS group {} (type: {}) received ping {}, sent pong {}", groupId, type, timestamp, pongMessage);
//            } catch (Exception e) {
//                log.error("BitMart WS group {} (type: {}) failed to send pong: {}", groupId, type, e.getMessage());
//            }
//            return;
//        }
//
//        if (!message.containsKey("data") || !message.containsKey(type.equals(SPOT_TYPE) ? "table" : "group")) {
////        log.debug("BitMart received non-data message for group {} (type: {}): {}", groupId, type, text);
//            return;
//        }
//        String channel = (String) message.get(type.equals(SPOT_TYPE) ? "table" : "group");
//        if ((type.equals(SPOT_TYPE) && !channel.equals("spot/depth5")) ||
//                (type.equals(FUTURES_TYPE) && !channel.equals("futures/depth20:" + symbols.get(0)))) {
////        log.debug("BitMart received irrelevant channel {} for group {} (type: {}): {}", channel, groupId, type, text);
//            return;
//        }
//        OrderBook orderBook;
//        if (type.equals(SPOT_TYPE)) {
//            List<Map<String, Object>> dataList = (List<Map<String, Object>>) message.get("data");
//            if (dataList.isEmpty()) {
////            log.debug("BitMart received empty data list for group {} (type: {}): {}", groupId, type, text);
//                return;
//            }
//            Map<String, Object> result = dataList.get(0);
//            String symbol = ((String) result.get("symbol")).replaceAll("[_$]", "").toUpperCase();
//            if (!symbols.contains(symbol)) {
////            log.warn("BitMart received unexpected symbol {} for group {} (type: {}), expected one of {}",
////                    symbol, groupId, type, symbols);
//                return;
//            }
//            String timestamp = result.get("ms_t").toString();
//            orderBook = parseOrderBook(result, symbol, type, timestamp);
//        } else {
//            Map<String, Object> result = (Map<String, Object>) message.get("data");
//            String symbol = ((String) result.get("symbol")).toUpperCase();
//            if (!symbols.contains(symbol)) {
////            log.warn("BitMart received unexpected symbol {} for group {} (type: {}), expected one of {}",
////                    symbol, groupId, type, symbols);
//                return;
//            }
//            String timestamp = result.get("ms_t").toString();
//            orderBook = parseFuturesOrderBook(result, symbol, type, timestamp);
//        }
//        if (orderBook.getBids().isEmpty() && orderBook.getAsks().isEmpty()) {
////        log.debug("BitMart order book for {} (type: {}, group {}): empty bids and asks", orderBook.getSymbol(), type, groupId);
//            return;
//        }
////    log.info("BitMart received order book for {} (type: {}, group {}): {} bids, {} asks",
////            orderBook.getSymbol(), type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
//        saveToRedis(orderBook);
//    }
//
//    private String decompressGzip(ByteString bytes) throws IOException {
//        ByteArrayInputStream bais = new ByteArrayInputStream(bytes.toByteArray());
//        try (GZIPInputStream gis = new GZIPInputStream(bais);
//             ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
//            byte[] buffer = new byte[1024];
//            int len;
//            while ((len = gis.read(buffer)) != -1) {
//                baos.write(buffer, 0, len);
//            }
//            return baos.toString("UTF-8");
//        } catch (IOException e) {
//            log.warn("BitMart GZIP decompression failed, trying raw string: {}", e.getMessage());
//            return bytes.utf8(); // Fallback для несжатых данных
//        }
//    }
//
//    private void reconnect(List<String> symbols, String type, int groupId) {
//        log.info("BitMart attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
//        try {
//            Thread.sleep(5000);
//            subscribeToSymbols(symbols, type, groupId);
//        } catch (InterruptedException e) {
//            log.error("BitMart reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
//        }
//    }
//
//    private void saveToRedis(OrderBook orderBook) {
//        try {
//            String key = String.format("ORDERBOOK_%s_%s_%s",
//                    EXCHANGE_NAME.toUpperCase(),
//                    orderBook.getType(),
//                    orderBook.getSymbol().replace("USDT", ""));
//            redisTemplate.opsForValue().set(key, orderBook);
////            log.debug("BitMart order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
//        } catch (Exception e) {
//            log.error("BitMart failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
//        }
//    }
//
//    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, String timestamp) {
//        OrderBook orderBook = new OrderBook();
//        orderBook.setExchange(EXCHANGE_NAME);
//        orderBook.setSymbol(symbol);
//        orderBook.setType(type);
//        orderBook.setLastUpdateId(Long.parseLong(timestamp));
//        orderBook.setTimestamp(Calendar.getInstance());
//
//        List<?> bidsData = (List<?>) data.getOrDefault("bids", new ArrayList<>());
//        List<OrderBook.OrderBookEntry> bids = bidsData.stream()
//                .map(bid -> (List<String>) bid)
//                .filter(bid -> bid.size() >= 2 && !bid.get(1).equals("0"))
//                .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
//                .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
//                .limit(10)
//                .collect(Collectors.toList());
//        orderBook.setBids(bids);
//
//        List<?> asksData = (List<?>) data.getOrDefault("asks", new ArrayList<>());
//        List<OrderBook.OrderBookEntry> asks = asksData.stream()
//                .map(ask -> (List<String>) ask)
//                .filter(ask -> ask.size() >= 2 && !ask.get(1).equals("0"))
//                .map(ask -> new OrderBook.OrderBookEntry(ask.get(0), ask.get(1)))
//                .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
//                .limit(10)
//                .collect(Collectors.toList());
//        orderBook.setAsks(asks);
//
//        return orderBook;
//    }
//
//    private OrderBook parseFuturesOrderBook(Map<String, Object> data, String symbol, String type, String timestamp) {
//        OrderBook orderBook = new OrderBook();
//        orderBook.setExchange(EXCHANGE_NAME);
//        orderBook.setSymbol(symbol);
//        orderBook.setType(type);
//        orderBook.setLastUpdateId(Long.parseLong(timestamp));
//        orderBook.setTimestamp(Calendar.getInstance());
//
//        List<Map<String, String>> depths = (List<Map<String, String>>) data.getOrDefault("depths", new ArrayList<>());
//        Integer way = (Integer) data.getOrDefault("way", 0);
//        List<OrderBook.OrderBookEntry> bids = new ArrayList<>();
//        List<OrderBook.OrderBookEntry> asks = new ArrayList<>();
//
//        if (way == 1) {
//            bids = depths.stream()
//                    .filter(depth -> !depth.get("vol").equals("0"))
//                    .map(depth -> new OrderBook.OrderBookEntry(depth.get("price"), depth.get("vol")))
//                    .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
//                    .limit(10)
//                    .collect(Collectors.toList());
//        } else if (way == 2) {
//            asks = depths.stream()
//                    .filter(depth -> !depth.get("vol").equals("0"))
//                    .map(depth -> new OrderBook.OrderBookEntry(depth.get("price"), depth.get("vol")))
//                    .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
//                    .limit(10)
//                    .collect(Collectors.toList());
//        }
//
//        orderBook.setBids(bids);
//        orderBook.setAsks(asks);
//
//        return orderBook;
//    }
//
//    @Override
//    public OrderBook getOrderBookFromRedis(String symbol, String type) {
//        try {
//            String key = String.format("ORDERBOOK_%s_%s_%s", EXCHANGE_NAME.toUpperCase(), type, symbol.replace("USDT", ""));
//            Object obj = redisTemplate.opsForValue().get(key);
//            if (obj instanceof OrderBook) {
//                return (OrderBook) obj;
//            } else {
//                log.warn("BitMart order book for {} (type: {}) not found in Redis", symbol, type);
//                return null;
//            }
//        } catch (Exception e) {
//            log.error("BitMart failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
//            return null;
//        }
//    }
//
//    @Override
//    public void unsubscribeFromSymbols(List<String> symbols, String type, int groupId) {
//        Map<Integer, WebSocket> sockets = webSockets.getOrDefault(type, new ConcurrentHashMap<>());
//        WebSocket webSocket = sockets.remove(groupId);
//        if (webSocket != null) {
//            try {
//                String unsubscribeMessage = type.equals(SPOT_TYPE)
//                        ? String.format("{\"op\": \"unsubscribe\", \"args\": [\"spot/depth5:%s\"]}", symbols.get(0).replace("USDT", "_USDT"))
//                        : String.format("{\"action\": \"unsubscribe\", \"args\": [\"futures/depth20:%s\"]}", symbols.get(0));
//                webSocket.send(unsubscribeMessage);
//                webSocket.close(1000, "Unsubscribed from symbols");
//                log.info("BitMart unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
//            } catch (Exception e) {
//                log.error("BitMart failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
//            }
//        }
//    }
//
//    @Override
//    public List<TokenType> getSupportedTokenType() {
//        return List.of(TokenType.SPOT, TokenType.FUTURES);
//    }
//}