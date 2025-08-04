#!/bin/bash

echo "=== Тестирование исправления Docker аргументов ==="

# Остановка всех контейнеров
echo "Остановка всех контейнеров..."
docker-compose -f docker-compose.microservices-fixed.yml down 2>/dev/null || true

# Удаление старых образов
echo "Удаление старых образов..."
docker rmi cex_arbi_test_task_binance-service 2>/dev/null || true

# Сборка нового образа
echo "Сборка нового образа..."
docker-compose -f docker-compose.microservices-fixed.yml build binance-service

# Запуск Redis
echo "Запуск Redis..."
docker-compose -f docker-compose.microservices-fixed.yml up -d redis
sleep 5

# Запуск Binance сервиса
echo "Запуск Binance сервиса..."
docker-compose -f docker-compose.microservices-fixed.yml up -d binance-service

# Ожидание и проверка логов
echo "Ожидание запуска..."
sleep 10

echo "=== Логи Binance сервиса ==="
docker-compose -f docker-compose.microservices-fixed.yml logs binance-service

# Проверка статуса
echo ""
echo "=== Статус контейнеров ==="
docker-compose -f docker-compose.microservices-fixed.yml ps

# Остановка
echo ""
echo "Остановка..."
docker-compose -f docker-compose.microservices-fixed.yml down 