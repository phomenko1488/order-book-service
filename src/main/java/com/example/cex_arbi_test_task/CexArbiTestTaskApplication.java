package com.example.cex_arbi_test_task;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class CexArbiTestTaskApplication {

    public static void main(String[] args) {
//        // Проверяем аргументы командной строки
//        if (args.length == 0) {
//            System.err.println("Ошибка: Необходимо указать название биржи в качестве аргумента");
//            System.err.println("Пример: java -jar app.jar BINANCE");
//            System.err.println("Доступные биржи: BINANCE, KUCOIN, LBANK, GATEIO, BINGX, BACKPACK, MEXC, OKX, POLONIEX, XT, HUOBI, COINEX, BYBIT, BITRUE, BITGET, BITMART, BITMAX");
//            System.exit(1);
//        }
//
//        String exchangeName = args[0].toUpperCase();
//        System.out.println("Запуск приложения для биржи: " + exchangeName);

//        FOR TEST ONE
        String exchangeName = "BINGX";

        // Устанавливаем системное свойство для использования в конфигурации
        System.setProperty("app.exchange", exchangeName);
        
        SpringApplication.run(CexArbiTestTaskApplication.class, args);
    }

}
