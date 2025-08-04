#!/bin/bash

echo "=== Проверка данных в Redis ==="

# Проверка всех ключей
echo "1. Все ключи в Redis:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e keys "*"

echo ""
echo "2. Ключи ORDERBOOK:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e keys "ORDERBOOK_*"

echo ""
echo "3. Количество ключей ORDERBOOK:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e dbsize

echo ""
echo "4. Пример данных ORDERBOOK (если есть):"
ORDERBOOK_KEYS=$(docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e keys "ORDERBOOK_*" | head -1)
if [ ! -z "$ORDERBOOK_KEYS" ]; then
    echo "Первый ключ: $ORDERBOOK_KEYS"
    docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e get "$ORDERBOOK_KEYS"
else
    echo "Ключи ORDERBOOK не найдены"
fi

echo ""
echo "5. Информация о Redis:"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e info keyspace 