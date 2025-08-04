#!/bin/bash

echo "Тестирование передачи аргументов в Docker..."

# Сборка образа
echo "Сборка образа..."
docker-compose -f docker-compose.microservices-fixed.yml build binance-service

# Тестирование одной биржи
echo "Тестирование Binance..."
docker-compose -f docker-compose.microservices-fixed.yml up -d redis
sleep 5
docker-compose -f docker-compose.microservices-fixed.yml up -d binance-service

# Проверка логов
echo "Проверка логов..."
sleep 10
docker-compose -f docker-compose.microservices-fixed.yml logs binance-service

# Остановка
echo "Остановка..."
docker-compose -f docker-compose.microservices-fixed.yml down 