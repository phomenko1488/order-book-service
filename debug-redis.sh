#!/bin/bash

echo "=== Отладка проблем с Redis ==="

# Проверка статуса контейнеров
echo "1. Статус контейнеров:"
docker-compose -f docker-compose.microservices-fixed.yml ps

echo ""
echo "2. Проверка Redis:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e ping

echo ""
echo "3. Ключи в Redis:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e keys "*"

echo ""
echo "4. Информация о Redis:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e info keyspace

echo ""
echo "5. Логи Binance сервиса:"
docker-compose -f docker-compose.microservices-fixed.yml logs --tail=50 binance-service

echo ""
echo "6. Проверка сетевого подключения к Redis:"
docker exec cex_arbi_binance ping -c 3 redis

echo ""
echo "7. Проверка переменных окружения:"
docker exec cex_arbi_binance env | grep REDIS 