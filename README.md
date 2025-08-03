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

## Исправления и улучшения

### Решены проблемы с OutOfMemoryError:
- **Ограничены пулы потоков**: Заменены неограниченные `newCachedThreadPool` на ограниченные `ThreadPoolExecutor`
- **Ограничены HTTP соединения**: Уменьшены лимиты `maxRequests` и `maxRequestsPerHost` в OkHttp
- **Добавлены настройки JVM**: Ограничение памяти, G1GC, heap dump при OOM
- **Оптимизированы пулы соединений**: Уменьшено количество одновременных соединений

### Добавлен Ping-Pong для WebSocket соединений:
- **Binance**: Ping каждые 30 секунд с JSON форматом `{"method":"ping"}`
- **OKX**: Ping каждые 15 секунд с текстовым форматом `"ping"`
- **Bybit**: Ping каждые 20 секунд с JSON форматом `{"op":"ping"}`
- **Huobi**: Ping каждые 10 секунд с JSON форматом `{"ping":timestamp}`
- **KuCoin**: Ping каждые 10 секунд с JSON форматом `{"id":timestamp,"type":"ping"}` (уже был)
- **Gate.io**: Ping каждые 10 секунд с JSON форматом `{"time":timestamp,"channel":"spot.ping"}` (уже был)
- **MEXC**: Ping каждые 15 секунд с JSON форматом `{"method":"ping","id":timestamp}`
- **Bitget**: Ping каждые 20 секунд с JSON форматом `{"op":"ping","args":[timestamp]}`
- **BingX**: Ping каждые 30 секунд с JSON форматом `{"id":"uuid","reqType":"ping"}`
- **CoinEx**: Ping каждые 10 секунд с JSON форматом `{"method":"server.ping","params":{},"id":timestamp}`
- **Bitrue**: Ping каждые 20 секунд с JSON форматом `{"action":"ping","ping":"uuid"}` (уже был)
- **XT**: Ping каждые 30 секунд с текстовым форматом `"ping"`
- **Poloniex**: Ping каждые 30 секунд с текстовым форматом `"ping"`
- **LBank**: Ping каждые 20 секунд с JSON форматом `{"action":"ping","ping":"uuid"}`
- **Backpack**: Ping каждые 30 секунд с JSON форматом `{"op":"ping"}`
- **BitMart**: Ping каждые 20 секунд с JSON форматом `{"op":"ping"}`

### Настройки JVM в Docker:
```yaml
JAVA_OPTS: "-Xmx2g -Xms1g -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/tmp"
```

### Оптимизации WebSocket соединений:
- **Правильное управление ресурсами**: Автоматическое закрытие ScheduledExecutorService при разрыве соединений
- **Graceful shutdown**: Корректное завершение ping-потоков с таймаутом 5 секунд
- **Логирование**: Добавлено debug-логирование для отслеживания ping/pong сообщений

### Исправления Redis конфигурации:
- **Убраны ClusterClientOptions**: Исправлена конфигурация для standalone Redis (не кластера)
- **Оптимизирован пул соединений**: Уменьшено количество соединений (maxTotal: 50, maxIdle: 10, minIdle: 5)
- **Добавлена валидация соединений**: Test on borrow/return/while idle для предотвращения использования неработающих соединений
- **Улучшена обработка ошибок**: Reject commands при отключении, cancel commands при неудачном переподключении
- **Отключено разделение соединений**: `shareNativeConnection=false` для предотвращения конфликтов
- **Увеличены таймауты**: Shutdown timeout увеличен до 5 секунд для graceful shutdown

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

