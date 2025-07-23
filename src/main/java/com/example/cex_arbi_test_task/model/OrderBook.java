package com.example.cex_arbi_test_task.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.Calendar;
import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class OrderBook implements Serializable {
    private String exchange; // Добавлено для хранения имени биржи
    private String symbol;   // Торговая пара, например, "BTCUSDT"
    private String type;     // "SPOT" или "FUTURES"
    private Long lastUpdateId;
    private List<OrderBookEntry> bids;
    private List<OrderBookEntry> asks;
    private Calendar timestamp;

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class OrderBookEntry implements Serializable {
        private String price;
        private String quantity;
    }
}