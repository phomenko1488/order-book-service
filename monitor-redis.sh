#!/bin/bash

echo "=== Мониторинг Redis в реальном времени ==="

# Проверка подключения к Redis
echo "1. Проверка подключения к Redis..."
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e ping

echo ""
echo "2. Мониторинг команд Redis (Ctrl+C для остановки)..."
echo "Ожидайте появления ключей ORDERBOOK_*"
docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e monitor 