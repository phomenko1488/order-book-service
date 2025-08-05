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
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.zip.GZIPInputStream;

/**
 * Сервис для получения ордербуков с биржи Gate.io для SPOT и FUTURES пар X/USDT.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class GateIOOrderBookService implements ExchangeOrderBookService {
    private final RedisTemplate<String, Object> redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final OkHttpClient okHttpClient = getClient();
    private final Map<String, Map<Integer, WebSocket>> webSockets = new ConcurrentHashMap<>();
    private final Map<String, List<String>> activeSymbolsByType = new ConcurrentHashMap<>();
    private final Map<String, OrderBook> localOrderBooks = new ConcurrentHashMap<>();
    private static final int SYMBOLS_PER_STREAM = 1;
    private static final String EXCHANGE_NAME = "GateIO";
    private static final String SPOT_TYPE = "SPOT";
    private static final String FUTURES_TYPE = "FUTURES";
    private static final int ORDERBOOK_DEPTH = 10;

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
            log.info("GateIO {}: Created {} symbol groups, first symbol: {}", type, symbolGroups.size(),
                    symbolGroups.isEmpty() ? "none" : symbolGroups.get(0).get(0));

            activeSymbolsByType.put(type, symbols);
            for (int i = 0; i < symbolGroups.size(); i++) {
                int finalI = i;
                List<String> list = symbolGroups.get(finalI);
                subscribeToSymbols(list, type, finalI);
//                try {
//                    Thread.sleep(1000);
//                } catch (InterruptedException e) {
//                    throw new RuntimeException(e);
//                }
                log.info("subscribed {} {}",finalI,list.get(0));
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
                ? "https://api.gateio.ws/api/v4/spot/currency_pairs"
                : "https://api.gateio.ws/api/v4/futures/usdt/contracts";
        Request request = new Request.Builder().url(endpoint).build();
        try (Response response = okHttpClient.newCall(request).execute()) {
            if (!response.isSuccessful()) throw new IOException("Unexpected code " + response);
            String content = response.body().string();
//            log.info(content);
            List<Map<String, Object>> symbolsData = objectMapper.readValue(content, List.class);
            return symbolsData.stream()
                    .filter(symbol -> instType.equals("SPOT") ? "tradable".equals(symbol.get("trade_status")) : true)
                    .map(symbol -> instType.equals("SPOT") ? (String) symbol.get("id") : (String) symbol.get("name"))
                    .filter(symbol -> symbol.endsWith("_USDT"))
                    .map(symbol -> symbol.replace("_", "")) // Нормализуем: BTC_USDT -> BTCUSDT
                    .collect(Collectors.toList());
        } catch (Exception e) {
            log.error("Failed to load {} symbols for GateIO: {}", instType, e.getMessage());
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
        String wsUrl = type.equals("SPOT") ? "wss://api.gateio.ws/ws/v4/" : "wss://fx-ws.gateio.ws/v4/ws/usdt";
        try {
            Request request = new Request.Builder().url(wsUrl).build();
            WebSocket webSocket = okHttpClient.newWebSocket(request, new WebSocketListener() {
                private final ScheduledExecutorService pingScheduler = Executors.newSingleThreadScheduledExecutor();

                @Override
                public void onOpen(WebSocket webSocket, Response response) {
                    log.info("GateIO WebSocket for group {} (type: {}, first symbol: {}) connected", groupId, type, symbols.get(0));
                    String channel = type.equals("SPOT") ? "spot.order_book" : "futures.order_book";
                    String subscribeMessage = String.format("{\"time\":%s,\"channel\":\"%s\",\"event\":\"subscribe\",\"payload\":[%s,\"20\",\"" + (type.equals("SPOT") ? "1000ms" : "0") + "\"]}",
                            System.currentTimeMillis(),
                            channel,
                            symbols.stream().map(symbol -> "\"" + symbol.replace("USDT", "_USDT") + "\"").collect(Collectors.joining(",")));
//                    log.info("GateIO sending subscribe message: {}", subscribeMessage);
                    webSocket.send(subscribeMessage);
//                    log.info("GateIO subscribe message sent: {}", sent);
                    webSockets.computeIfAbsent(type, k -> new ConcurrentHashMap<>()).put(groupId, webSocket);

                    // Запускаем периодическую отправку ping
                    pingScheduler.scheduleAtFixedRate(() -> {
                        try {
                            String pingMessage = String.format("{\"time\":%s,\"channel\":\"%s.ping\"}", System.currentTimeMillis(),type.equals("SPOT")?"spot":"futures");
                            webSocket.send(pingMessage);
                            log.debug("GateIO sent ping for group {} (type: {}): {}", groupId, type, pingMessage);
                        } catch (Exception e) {
                            log.error("GateIO failed to send ping for group {} (type: {}): {}", groupId, type, e.getMessage());
                        }
                    }, 10, 10, TimeUnit.SECONDS);
                }

                @Override
                public void onMessage(WebSocket webSocket, String text) {
                    try {
                        log.debug("GateIO received WebSocket text message for group {} (type: {}): {}", groupId, type, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (!message.containsKey("result") || !message.containsKey("channel")) {
                            log.debug("GateIO received non-data text message for group {}: {}", groupId, text);
                            return;
                        }

                        String channel = (String) message.get("channel");
                        if (!channel.equals(type.equals("SPOT") ? "spot.order_book" : "futures.order_book")) {
                            return;
                        }
                        Map<String, Object> result = (Map<String, Object>) message.get("result");
                        String symbol = type.equals("SPOT") ? ((String) result.get("s")).replace("_", "") : ((String) result.get("contract")).replace("_", "");
                        if (!symbols.contains(symbol)) {
                            log.warn("GateIO received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    symbol, groupId, type, symbols);
                            return;
                        }
                        boolean isFull = "snapshot".equals(result.get("update"));
                        OrderBook orderBook = parseOrderBook(result, symbol, type, isFull);
//                        log.info("GateIO received order book for {} (type: {}, group {}): {} bids, {} asks",
//                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("GateIO error processing WebSocket text message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onMessage(WebSocket webSocket, ByteString bytes) {
                    try {
                        String text = decompressGzip(bytes);
                        log.debug("GateIO received WebSocket byte message for group {} (type: {}): {}", groupId, type, text);
                        Map<String, Object> message = objectMapper.readValue(text, Map.class);
                        if (!message.containsKey("result") || !message.containsKey("channel")) {
                            log.debug("GateIO received non-data byte message for group {}: {}", groupId, text);
                            return;
                        }

                        String channel = (String) message.get("channel");
                        if (!channel.equals(type.equals("SPOT") ? "spot.order_book" : "futures.order_book")) {
                            return;
                        }
                        Map<String, Object> result = (Map<String, Object>) message.get("result");
                        String symbol = type.equals("SPOT") ? ((String) result.get("s")).replace("_", "") : ((String) result.get("contract")).replace("_", "");
                        if (!symbols.contains(symbol)) {
                            log.warn("GateIO received unexpected symbol {} for group {} (type: {}), expected one of {}",
                                    symbol, groupId, type, symbols);
                            return;
                        }
                        boolean isFull = "snapshot".equals(result.get("update"));
                        OrderBook orderBook = parseOrderBook(result, symbol, type, isFull);
                        log.info("GateIO received order book for {} (type: {}, group {}): {} bids, {} asks",
                                symbol, type, groupId, orderBook.getBids().size(), orderBook.getAsks().size());
                        saveToRedis(orderBook);
                    } catch (Exception e) {
                        log.error("GateIO error processing WebSocket byte message for group {} (type: {}): {}", groupId, type, e.getMessage(), e);
                    }
                }

                @Override
                public void onFailure(WebSocket webSocket, Throwable t, Response response) {
                    log.error("GateIO WebSocket error for group {} (type: {}): {}", groupId, type, t.getMessage(), t);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    pingScheduler.shutdown();
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosing(WebSocket webSocket, int code, String reason) {
                    log.warn("GateIO WebSocket for group {} (type: {}) closing, code: {}, reason: {}", groupId, type, code, reason);
                    webSockets.getOrDefault(type, new ConcurrentHashMap<>()).remove(groupId);
                    pingScheduler.shutdown();
                    reconnect(symbols, type, groupId);
                }

                @Override
                public void onClosed(WebSocket webSocket, int code, String reason) {
                    log.warn("GateIO WebSocket for group {} (type: {}) closed, code: {}, reason: {}", groupId, type, code, reason);
                    pingScheduler.shutdown();
                }
            });
        } catch (Exception e) {
            log.error("GateIO failed to start WebSocket for group {} (type: {}): {}", groupId, type, e.getMessage());
            reconnect(symbols, type, groupId);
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
                String channel = type.equals("SPOT") ? "spot.order_book" : "futures.order_book";
                String unsubscribeMessage = String.format("{\"time\":%s,\"channel\":\"%s\",\"event\":\"unsubscribe\",\"payload\":[%s]}",
                        System.currentTimeMillis(),
                        channel,
                        symbols.stream().map(symbol -> "\"" + symbol.replace("USDT", "_USDT") + "\"").collect(Collectors.joining(",")));
                webSocket.send(unsubscribeMessage);
                webSocket.close(1000, "Unsubscribed from symbols");
                log.info("GateIO unsubscribed from symbols {} (type: {}, group: {})", symbols, type, groupId);
                symbols.forEach(symbol -> localOrderBooks.remove(symbol + "_" + type));
            } catch (Exception e) {
                log.error("GateIO failed to unsubscribe from symbols {} (type: {}, group: {}): {}", symbols, type, groupId, e.getMessage());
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
        log.info("GateIO attempting to reconnect WebSocket for group {} (type: {}) in 5 seconds...", groupId, type);
        try {
            Thread.sleep(5000);
            startWebSocket(symbols, type, groupId);
        } catch (InterruptedException e) {
            log.error("GateIO reconnect interrupted for group {} (type: {}): {}", groupId, type, e.getMessage());
        }
    }

    /**
     * Сохраняет ордербук в Redis с ключом формата ORDERBOOK_GATEIO_TYPE_SYMBOL.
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
//            log.debug("GateIO order book for {} (type: {}) saved to Redis", orderBook.getSymbol(), orderBook.getType());
        } catch (Exception e) {
            log.error("GateIO failed to save order book for {} (type: {}): {}", orderBook.getSymbol(), orderBook.getType(), e.getMessage());
        }
    }

    /**
     * Парсит данные ордербука из WebSocket-сообщения.
     *
     * @param data    данные сообщения
     * @param symbol  торговая пара
     * @param type    тип ("SPOT" или "FUTURES")
     * @param isFull  true для snapshot, false для delta
     * @return объект OrderBook
     */
    private OrderBook parseOrderBook(Map<String, Object> data, String symbol, String type, boolean isFull) {
        String orderBookKey = symbol + "_" + type;
        OrderBook orderBook;

        if (isFull) {
            orderBook = new OrderBook();
            orderBook.setExchange(EXCHANGE_NAME);
            orderBook.setSymbol(symbol);
            orderBook.setType(type);
            orderBook.setLastUpdateId(Long.valueOf(data.getOrDefault(type.equals("SPOT") ? "lastUpdateId" : "id", "0").toString()));
            orderBook.setTimestamp(Calendar.getInstance());

            List<?> bidsData = (List<?>) data.get("bids");
            List<OrderBook.OrderBookEntry> bids;
            if (type.equals("SPOT")) {
                bids = bidsData.stream()
                        .map(bid -> (List<String>) bid)
                        .filter(bid -> bid.size() >= 2 && !bid.get(1).equals("0"))
                        .map(bid -> new OrderBook.OrderBookEntry(bid.get(0), bid.get(1)))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            } else {
                bids = bidsData.stream()
                        .map(bid -> (Map<String, Object>) bid)
                        .filter(bid -> !bid.get("s").toString().equals("0"))
                        .map(bid -> new OrderBook.OrderBookEntry(bid.get("p").toString(), bid.get("s").toString()))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(b.getPrice()), Double.parseDouble(a.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            }
            orderBook.setBids(bids);

            List<?> asksData = (List<?>) data.get("asks");
            List<OrderBook.OrderBookEntry> asks;
            if (type.equals("SPOT")) {
                asks = asksData.stream()
                        .map(ask -> (List<String>) ask)
                        .filter(ask -> ask.size() >= 2 && !ask.get(1).equals("0"))
                        .map(ask -> new OrderBook.OrderBookEntry(ask.get(0), ask.get(1)))
                        .sorted((a, b) -> Double.compare(Double.parseDouble(a.getPrice()), Double.parseDouble(b.getPrice())))
                        .limit(ORDERBOOK_DEPTH)
                        .collect(Collectors.toList());
            } else {
                asks = asksData.stream()
                        .map(ask -> (Map<String, Object>) ask)
                        .filter(ask -> !ask.get("s").toString().equals("0"))
                        .map(ask -> new OrderBook.OrderBookEntry(ask.get("p").toString(), ask.get("s").toString()))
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
                orderBook.setLastUpdateId(Long.valueOf(data.getOrDefault(type.equals("SPOT") ? "lastUpdateId" : "id", "0").toString()));
                orderBook.setTimestamp(Calendar.getInstance());
                orderBook.setBids(new ArrayList<>());
                orderBook.setAsks(new ArrayList<>());
            } else {
                orderBook.setLastUpdateId(Long.valueOf(data.getOrDefault(type.equals("SPOT") ? "lastUpdateId" : "id", "0").toString()));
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

            List<?> bidsData = (List<?>) data.get("bids");
            if (type.equals("SPOT")) {
                for (Object bidObj : bidsData) {
                    List<String> bid = (List<String>) bidObj;
                    if (bid.size() < 2) continue;
                    String price = bid.get(0);
                    String size = bid.get(1);
                    if (size.equals("0")) {
                        bidMap.remove(price);
                    } else {
                        bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                    }
                }
            } else {
                for (Object bidObj : bidsData) {
                    Map<String, Object> bid = (Map<String, Object>) bidObj;
                    String price = bid.get("p").toString();
                    String size = bid.get("s").toString();
                    if (size.equals("0")) {
                        bidMap.remove(price);
                    } else {
                        bidMap.put(price, new OrderBook.OrderBookEntry(price, size));
                    }
                }
            }

            List<?> asksData = (List<?>) data.get("asks");
            if (type.equals("SPOT")) {
                for (Object askObj : asksData) {
                    List<String> ask = (List<String>) askObj;
                    if (ask.size() < 2) continue;
                    String price = ask.get(0);
                    String size = ask.get(1);
                    if (size.equals("0")) {
                        askMap.remove(price);
                    } else {
                        askMap.put(price, new OrderBook.OrderBookEntry(price, size));
                    }
                }
            } else {
                for (Object askObj : asksData) {
                    Map<String, Object> ask = (Map<String, Object>) askObj;
                    String price = ask.get("p").toString();
                    String size = ask.get("s").toString();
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
            } else {
                log.warn("GateIO order book for {} (type: {}) not found in Redis", symbol, type);
                return null;
            }
        } catch (Exception e) {
            log.error("GateIO failed to retrieve order book for {} (type: {}): {}", symbol, type, e.getMessage());
            return null;
        }
    }

    @Override
    public List<TokenType> getSupportedTokenType() {
        return List.of(TokenType.SPOT, TokenType.FUTURES);
    }
}