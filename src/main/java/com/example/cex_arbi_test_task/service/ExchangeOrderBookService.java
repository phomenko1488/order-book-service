package com.example.cex_arbi_test_task.service;

import com.example.cex_arbi_test_task.model.OrderBook;
import com.example.cex_arbi_test_task.model.TokenType;

import java.util.List;

/**
 * Интерфейс для сервисов получения ордербуков с криптовалютных бирж.
 */
public interface ExchangeOrderBookService {
    /**
     * Инициализирует сервис, загружая торговые пары и устанавливая WebSocket-соединения.
     */
    void init();

    /**
     * Получает ордербук из Redis для указанной торговой пары.
     *
     * @param symbol торговая пара (например, "BTCUSDT")
     * @param type   тип ("SPOT" или "FUTURES")
     * @return ордербук или null, если не найден
     */
    OrderBook getOrderBookFromRedis(String symbol, String type);

    /**
     * Возвращает список всех поддерживаемых токенов для указанного типа.
     *
     * @param type тип ("SPOT" или "FUTURES")
     * @return список торговых пар (например, ["BTCUSDT", "ETHUSDT"])
     */
    List<String> getAllSupportedTokens(String type);

    /**
     * Подписывается на обновления ордербуков для указанных символов.
     *
     * @param symbols список торговых пар
     * @param type    тип ("SPOT" или "FUTURES")
     * @param groupId идентификатор группы
     */
    void subscribeToSymbols(List<String> symbols, String type, int groupId);

    /**
     * Отписывается от обновлений ордербуков для указанных символов.
     *
     * @param symbols список торговых пар
     * @param type    тип ("SPOT" или "FUTURES")
     * @param groupId идентификатор группы
     */
    void unsubscribeFromSymbols(List<String> symbols, String type, int groupId);

    List<TokenType> getSupportedTokenType();
}