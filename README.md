# ARBHUB-Orderbook

## Описание

Этот проект — Spring Boot приложение для агрегации и отслеживания ордербуков различных криптовалютных бирж с использованием Redis для хранения данных. 

## Быстрый старт через Docker Compose

1. Убедитесь, что у вас установлены [Docker](https://www.docker.com/) и [Docker Compose](https://docs.docker.com/compose/).
2. Клонируйте репозиторий и перейдите в папку проекта.
3. Создать сеть: docker network create service-network (требуется запустить только один раз)
4. Соберите и запустите сервисы:

```bash
docker-compose -f docker-compose.dev.yml up --build -d
```


4. Приложение будет доступно на [http://localhost:8080](http://localhost:8080)

## Переменные окружения

- `REDIS_HOST` — адрес Redis (по умолчанию: `redis` в docker-compose)
- `REDIS_PORT` — порт Redis (по умолчанию: `6379`)
- `JAVA_OPTS` — настройки JVM для ограничения памяти

## Структура docker-compose

- `app` — Java Spring Boot сервис
- `redis` — in-memory база данных для хранения ордербуков

## Сборка и запуск вручную

```bash
mvn clean package
java -jar target/cex_arbi_test_task-0.0.1-SNAPSHOT.jar
```

## Поддерживаемые биржи и типы рынков

| Биржа      | SPOT | FUTURES |
|------------|:----:|:-------:|
| BINANCE    | 🟢   | 🟢      |
| BACKPACK   | 🟢   | 🔴      |
| BINGX      | 🟢   | 🟢      |
| BITGET     | 🟢   | 🟢      |
| BITMART    | 🟢   | 🟢      |
| BITRUE     | 🟢   | 🔴      |
| BYBIT      | 🟢   | 🟢      |
| COINEX     | 🟢   | 🟢      |
| GATE.IO    | 🟢   | 🟢      |
| HUOBI      | 🟢   | 🟢      |
| KUCOIN     | 🟢   | 🟢      |
| LBANK      | 🟢   | 🔴      |
| MEXC       | 🟢   | 🟢      |
| OKX        | 🟢   | 🟢      |
| POLONIEX   | 🟢   | 🟢      |
| XT         | 🟢   | 🟢      |

