# CEX Arbitrage Test Task

## Описание
Приложение для мониторинга стаканов заявок на различных криптобиржах с поддержкой множественных WebSocket-соединений.

## Архитектура

### Микросервисная архитектура (рекомендуется)
Для решения проблемы перегрузки одного приложения множественными WebSocket-соединениями реализована **микросервисная архитектура**:

- **Каждая биржа работает в отдельном Docker контейнере**
- **Общий Redis** для хранения данных ордербуков
- **Изолированные ресурсы** для каждого сервиса
- **Масштабируемость** - можно запускать только нужные биржи

### Монолитная архитектура (для тестирования)
Для тестирования отдельных бирж можно использовать монолитную архитектуру с одной биржей.

## Быстрый старт

### Использование Makefile (рекомендуется)
```bash
# Показать справку по командам
make help

# Запустить все микросервисы
make build && make start

# Тестировать одну биржу
make test-single EXCHANGE=KUCOIN

# Просмотр логов
make logs SERVICE=binance-service

# Мониторинг Redis
make redis-monitor
```

## Запуск приложения

### Микросервисная архитектура (рекомендуется)

#### Быстрый запуск всех бирж
```bash
# Сборка и запуск всех микросервисов
docker-compose -f docker-compose.microservices.yml build
docker-compose -f docker-compose.microservices.yml up -d

# Проверка статуса
docker-compose -f docker-compose.microservices.yml ps

# Просмотр логов конкретной биржи
docker-compose -f docker-compose.microservices.yml logs -f binance-service

# Остановка всех сервисов
docker-compose -f docker-compose.microservices.yml down
```

#### Управление микросервисами
```bash
# Запуск только определенных бирж
docker-compose -f docker-compose.microservices.yml up -d binance-service kucoin-service

# Мониторинг Redis
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e monitor

# Проверка здоровья сервисов
docker-compose -f docker-compose.microservices.yml ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"

# Просмотр использования ресурсов
docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}"
```

### Монолитная архитектура (для тестирования)

#### С Docker
```bash
# Запуск с одной биржей (по умолчанию Binance)
docker-compose up -d

# Запуск с конкретной биржей
EXCHANGE=KUCOIN docker-compose -f docker-compose.single.yml up -d

# Или через переменную окружения
export EXCHANGE=KUCOIN
docker-compose -f docker-compose.single.yml up -d
```

#### Без Docker
```bash
# Запуск с одной биржей (по умолчанию Binance)
./mvnw spring-boot:run

# Запуск с конкретной биржей
java -jar target/cex_arbi_test_task-0.0.1-SNAPSHOT.jar KUCOIN
```

## Преимущества микросервисной архитектуры

### Решение проблемы перегрузки
- **Изоляция ресурсов**: Каждая биржа работает в отдельном контейнере
- **Масштабируемость**: Можно запускать только нужные биржи
- **Отказоустойчивость**: Падение одной биржи не влияет на другие
- **Мониторинг**: Детальный контроль над каждым сервисом

### Оптимизация ресурсов
- **Память**: 2GB на сервис вместо 8GB+ для монолита
- **CPU**: Распределение нагрузки между контейнерами
- **Сеть**: Изолированные WebSocket-соединения

## Важные настройки JVM для множественных WebSocket

### Микросервисная архитектура (рекомендуется)
Каждый контейнер использует оптимизированные настройки:
```yaml
JAVA_OPTS: -Xmx2g -Xms1g -XX:MaxMetaspaceSize=512m -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:G1HeapRegionSize=16m -XX:+UseStringDeduplication -Djava.util.concurrent.ForkJoinPool.common.parallelism=4 -Djava.net.preferIPv4Stack=true -Dio.netty.leakDetection.level=disabled
```

### Монолитная архитектура (для тестирования)
Для предотвращения ошибки `OutOfMemoryError: unable to create native thread` при работе с множественными WebSocket-соединениями, используйте следующие параметры:

```bash
java -Xmx4g -Xms2g \
     -XX:MaxMetaspaceSize=1g \
     -XX:+UseG1GC \
     -XX:MaxGCPauseMillis=200 \
     -XX:G1HeapRegionSize=16m \
     -XX:+UseStringDeduplication \
     -Djava.util.concurrent.ForkJoinPool.common.parallelism=8 \
     -Djava.net.preferIPv4Stack=true \
     -Dio.netty.leakDetection.level=disabled \
     -jar target/cex_arbi_test_task-0.0.1-SNAPSHOT.jar
```

### Параметры для Docker
Добавьте в `docker-compose.yml`:
```yaml
environment:
  - JAVA_OPTS=-Xmx4g -Xms2g -XX:MaxMetaspaceSize=1g -XX:+UseG1GC -XX:MaxGCPauseMillis=200 -XX:G1HeapRegionSize=16m -XX:+UseStringDeduplication -Djava.util.concurrent.ForkJoinPool.common.parallelism=8 -Djava.net.preferIPv4Stack=true -Dio.netty.leakDetection.level=disabled
```

## Конфигурация WebSocket

### Микросервисная архитектура
Каждый сервис имеет оптимизированные настройки для одной биржи:

#### Лимиты соединений (на сервис)
- **Максимум соединений на хост**: 200
- **Общее количество соединений**: 1000
- **Пул потоков для WebSocket**: 100 потоков
- **Пул соединений**: 100 соединений

#### Биржи и их настройки
- **Binance**: 10 символов на поток
- **KuCoin**: 100 символов на поток
- **LBank**: 100 символов на поток
- **Gate.io**: 1 символ на поток (много соединений)
- **BingX**: 1 символ на поток
- **Backpack**: 1 символ на поток
- **MEXC Futures**: 1 символ на поток

### Монолитная архитектура
Приложение поддерживает множественные WebSocket-соединения к разным биржам:

#### Лимиты соединений
- **Максимум соединений на хост**: 1000
- **Общее количество соединений**: 10000
- **Пул потоков для WebSocket**: 500 потоков
- **Пул соединений**: 500 соединений

## Мониторинг

### Микросервисная архитектура
Каждый сервис включает мониторинг:
- **ThreadMonitorService**: Мониторинг потоков каждые 30 секунд
- **WebSocketMonitorService**: Детальный мониторинг WebSocket-соединений
- **Docker мониторинг**: `docker-compose -f docker-compose.microservices.yml ps`
- **Redis мониторинг**: `docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e monitor`
- **Проверка здоровья**: `docker-compose -f docker-compose.microservices.yml ps --format "table {{.Name}}\t{{.Status}}"`

#### Расширенный мониторинг с Prometheus и Grafana
```bash
# Запуск системы мониторинга
docker-compose -f docker-compose.monitoring.yml up -d

# Доступ к интерфейсам:
# Prometheus: http://localhost:9090
# Grafana: http://localhost:3000 (admin/admin)
# Redis Exporter: http://localhost:9121/metrics
```

### Монолитная архитектура
Приложение включает расширенный мониторинг:
- **ThreadMonitorService**: Мониторинг потоков каждые 30 секунд
- **WebSocketMonitorService**: Детальный мониторинг WebSocket-соединений
- Автоматические предупреждения при превышении лимитов

## Конфигурация

Основные настройки находятся в `src/main/resources/application.properties`:
- Настройки пулов потоков для WebSocket
- Конфигурация Redis с увеличенными лимитами
- Лимиты WebSocket-соединений
- Логирование

## Устранение проблем

### Ошибка "unable to create native thread"
1. Убедитесь, что используются правильные параметры JVM (см. выше)
2. Проверьте лимиты системы: `ulimit -u` (рекомендуется > 10000)
3. Мониторьте количество потоков в логах приложения
4. При необходимости увеличьте лимиты системы

### Проблемы с WebSocket-соединениями
1. Проверьте мониторинг WebSocket в логах
2. Убедитесь, что достаточно памяти для соединений
3. Проверьте сетевые лимиты: `ulimit -n` (рекомендуется > 10000)

### Примеры использования

### Запуск всех бирж
```bash
# Сборка и запуск всех микросервисов
make build
make start

# Проверка статуса
make status

# Или используйте исправленный файл напрямую
docker-compose -f docker-compose.microservices-fixed.yml up -d

# Тестирование исправления
chmod +x test-simple.sh
./test-simple.sh

# Отладка проблем с Redis
chmod +x debug-redis.sh
./debug-redis.sh

# Мониторинг Redis в реальном времени
chmod +x monitor-redis.sh
./monitor-redis.sh

# Проверка данных в Redis
chmod +x check-redis-data.sh
./check-redis-data.sh
```

### Тестирование одной биржи
```bash
# Тестирование Binance
make test-single EXCHANGE=BINANCE

# Тестирование KuCoin
make test-single EXCHANGE=KUCOIN

# Просмотр логов
make test-single-logs
```

### Мониторинг и отладка
```bash
# Просмотр логов конкретной биржи
make logs SERVICE=binance-service

# Мониторинг Redis
make redis-monitor

# Проверка данных в Redis
make redis-keys

# Остановка всех сервисов
make stop
```

### Альтернативно (прямые Docker команды)
```bash
# Сборка и запуск всех микросервисов
docker-compose -f docker-compose.microservices.yml build
docker-compose -f docker-compose.microservices.yml up -d

# Тестирование одной биржи
EXCHANGE=KUCOIN docker-compose -f docker-compose.single.yml up -d

# Просмотр логов
docker-compose -f docker-compose.microservices.yml logs -f binance-service
```

## Системные требования

### Микросервисная архитектура (рекомендуется)
- **RAM**: Минимум 8GB (2GB на сервис × 4 сервиса), рекомендуется 16GB+
- **CPU**: Многоядерный процессор для параллельной обработки
- **Сеть**: Стабильное интернет-соединение для множественных WebSocket
- **Docker**: Версия 20.10+
- **Docker Compose**: Версия 2.0+
- **Файловые дескрипторы**: `ulimit -n 10000`
- **Процессы**: `ulimit -u 10000`

### Монолитная архитектура (для тестирования)
- **RAM**: Минимум 4GB, рекомендуется 8GB+
- **CPU**: Многоядерный процессор для параллельной обработки
- **Сеть**: Стабильное интернет-соединение для множественных WebSocket
- **Файловые дескрипторы**: `ulimit -n 10000`
- **Процессы**: `ulimit -u 10000`

