package com.example.cex_arbi_test_task.config;

import com.example.cex_arbi_test_task.service.*;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Configuration
@Slf4j
public class ExchangeConfig {

    @Autowired
    private BackpackOrderBookService backpackService;
    @Autowired
    private BinanceOrderBookService binanceService;
    @Autowired
    private BingXOrderBookService bingXService;
    @Autowired
    private BitgetOrderBookService bitgetService;
    @Autowired
    private BitrueOrderBookService bitrueService;
    @Autowired
    private BitMartOrderBookService bitmartService;
    @Autowired
    private BybitOrderBookService bybitService;
    @Autowired
    private CoinExOrderBookService coinExService;
    @Autowired
    private GateIOOrderBookService gateIOService;
    @Autowired
    private HuobiOrderBookService huobiService;
    @Autowired
    private KucoinOrderBookService kucoinService;
    @Autowired
    private LbankOrderBookService lbankService;
    @Autowired
    private MEXCOrderBookService mexcService;
    @Autowired
    private OKXOrderBookService okxService;
    @Autowired
    private PoloniexOrderBookService poloniexService;
    @Autowired
    private XTOrderBookService xtService;

    @Bean
    @Primary
    public Map<String, ExchangeOrderBookService> exchangeServices() {
        String exchangeName = System.getProperty("app.exchange", "BINANCE");
        log.info("Инициализация конфигурации для биржи: {}", exchangeName);
        
        Map<String, ExchangeOrderBookService> services = new ConcurrentHashMap<>();
        
        switch (exchangeName) {
            case "BINANCE":
                services.put("Binance", binanceService);
                break;
            case "BACKPACK":
                services.put("Backpack", backpackService);
                break;
            case "BINGX":
                services.put("BingX", bingXService);
                break;
            case "BITGET":
                services.put("Bitget", bitgetService);
                break;
            case "BITMART":
                services.put("Bitmart", bitmartService);
                break;
            case "BITRUE":
                services.put("Bitrue", bitrueService);
                break;
            case "BYBIT":
                services.put("Bybit", bybitService);
                break;
            case "COINEX":
                services.put("CoinEx", coinExService);
                break;
            case "GATEIO":
                services.put("Gate.io", gateIOService);
                break;
            case "HUOBI":
                services.put("Huobi", huobiService);
                break;
            case "KUCOIN":
                services.put("KuCoin", kucoinService);
                break;
            case "LBANK":
                services.put("LBank", lbankService);
                break;
            case "MEXC":
                services.put("MEXC", mexcService);
                break;
            case "OKX":
                services.put("OKX", okxService);
                break;
            case "POLONIEX":
                services.put("Poloniex", poloniexService);
                break;
            case "XT":
                services.put("XT", xtService);
                break;
            default:
                log.error("Неизвестная биржа: {}. Используется Binance по умолчанию", exchangeName);
                services.put("Binance", binanceService);
                break;
        }
        
        log.info("Активные сервисы: {}", services.keySet());
        return services;
    }

    @Bean
    public Map<String, Integer> symbolsPerStreamMap() {
        String exchangeName = System.getProperty("app.exchange", "BINANCE");
        Map<String, Integer> map = new ConcurrentHashMap<>();
        
        switch (exchangeName) {
            case "BINANCE":
                map.put("Binance", 20);
                break;
            case "BACKPACK":
                map.put("Backpack", 1);
                break;
            case "BINGX":
                map.put("BingX", 25);
                break;
            case "BITGET":
                map.put("Bitget", 10);
                break;
            case "BITMART":
                map.put("Bitmart", 1);
                break;
            case "BITRUE":
                map.put("Bitrue", 25);
                break;
            case "BYBIT":
                map.put("Bybit", 10);
                break;
            case "COINEX":
                map.put("CoinEx", 10);
                break;
            case "GATEIO":
                map.put("Gate.io", 1);
                break;
            case "HUOBI":
                map.put("Huobi", 10);
                break;
            case "KUCOIN":
                map.put("KuCoin", 100);
                break;
            case "LBANK":
                map.put("LBank", 100);
                break;
            case "MEXC":
                map.put("MEXC", 1);
                break;
            case "OKX":
                map.put("OKX", 10);
                break;
            case "POLONIEX":
                map.put("Poloniex", 1);
                break;
            case "XT":
                map.put("XT", 10);
                break;
            default:
                map.put("Binance", 10);
                break;
        }
        
        return map;
    }
} 