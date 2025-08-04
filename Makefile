# Makefile для управления CEX Arbitrage микросервисами

.PHONY: help build start stop restart status logs monitor clean test-single

# Переменные
MICROSERVICES_COMPOSE = docker-compose.microservices-fixed.yml
SINGLE_COMPOSE = docker-compose.single.yml
MONITORING_COMPOSE = docker-compose.monitoring.yml

# Цвета для вывода
GREEN = \033[0;32m
YELLOW = \033[1;33m
RED = \033[0;31m
NC = \033[0m # No Color

help: ## Показать справку
	@echo "$(GREEN)CEX Arbitrage Test Task - Управление микросервисами$(NC)"
	@echo ""
	@echo "$(YELLOW)Основные команды:$(NC)"
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  $(GREEN)%-15s$(NC) %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@echo ""
	@echo "$(YELLOW)Примеры использования:$(NC)"
	@echo "  make start                    # Запустить все микросервисы"
	@echo "  make test-single EXCHANGE=KUCOIN  # Тестировать одну биржу"
	@echo "  make logs SERVICE=binance-service # Логи конкретного сервиса"
	@echo "  make monitor                  # Запустить систему мониторинга"

build: ## Собрать все Docker образы
	@echo "$(GREEN)Сборка микросервисов...$(NC)"
	docker-compose -f $(MICROSERVICES_COMPOSE) build

start: ## Запустить все микросервисы
	@echo "$(GREEN)Запуск всех микросервисов...$(NC)"
	docker-compose -f $(MICROSERVICES_COMPOSE) up -d

stop: ## Остановить все микросервисы
	@echo "$(YELLOW)Остановка всех микросервисов...$(NC)"
	docker-compose -f $(MICROSERVICES_COMPOSE) down

restart: stop start ## Перезапустить все микросервисы

status: ## Показать статус всех сервисов
	@echo "$(GREEN)Статус микросервисов:$(NC)"
	docker-compose -f $(MICROSERVICES_COMPOSE) ps
	@echo ""
	@echo "$(GREEN)Использование ресурсов:$(NC)"
	docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}"

logs: ## Показать логи (используйте SERVICE=имя_сервиса)
	@if [ -z "$(SERVICE)" ]; then \
		echo "$(RED)Укажите сервис: make logs SERVICE=binance-service$(NC)"; \
		echo "Доступные сервисы:"; \
		docker-compose -f $(MICROSERVICES_COMPOSE) config --services; \
	else \
		docker-compose -f $(MICROSERVICES_COMPOSE) logs -f $(SERVICE); \
	fi

monitor: ## Запустить систему мониторинга (Prometheus + Grafana)
	@echo "$(GREEN)Запуск системы мониторинга...$(NC)"
	docker-compose -f $(MONITORING_COMPOSE) up -d
	@echo "$(GREEN)Мониторинг запущен:$(NC)"
	@echo "  Prometheus: http://localhost:9090"
	@echo "  Grafana: http://localhost:3000 (admin/admin)"
	@echo "  Redis Exporter: http://localhost:9121/metrics"

monitor-stop: ## Остановить систему мониторинга
	@echo "$(YELLOW)Остановка системы мониторинга...$(NC)"
	docker-compose -f $(MONITORING_COMPOSE) down

test-single: ## Тестировать одну биржу (используйте EXCHANGE=имя_биржи)
	@if [ -z "$(EXCHANGE)" ]; then \
		echo "$(RED)Укажите биржу: make test-single EXCHANGE=BINANCE$(NC)"; \
		echo "Доступные биржи: BINANCE, KUCOIN, LBANK, GATEIO, BINGX, BACKPACK, MEXC, OKX, POLONIEX, XT, HUOBI, COINEX, BYBIT, BITRUE, BITGET, BITMART, BITMAX"; \
	else \
		echo "$(GREEN)Тестирование биржи: $(EXCHANGE)$(NC)"; \
		EXCHANGE=$(EXCHANGE) docker-compose -f $(SINGLE_COMPOSE) up -d; \
	fi

test-single-logs: ## Логи тестирования одной биржи
	docker-compose -f $(SINGLE_COMPOSE) logs -f exchange-service

test-single-stop: ## Остановить тестирование одной биржи
	@echo "$(YELLOW)Остановка тестирования...$(NC)"
	docker-compose -f $(SINGLE_COMPOSE) down

redis-monitor: ## Мониторинг Redis в реальном времени
	@echo "$(GREEN)Мониторинг Redis...$(NC)"
	docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e monitor

redis-keys: ## Показать все ключи в Redis
	@echo "$(GREEN)Ключи в Redis:$(NC)"
	docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e keys "*"

redis-info: ## Информация о Redis
	@echo "$(GREEN)Информация о Redis:$(NC)"
	docker exec -it cex_arbi_redis redis-cli -a 582398e8811b1df32fd8d3b0c526539e info

debug: ## Отладка проблем с Redis
	@echo "$(GREEN)Запуск отладки...$(NC)"
	chmod +x debug-redis.sh && ./debug-redis.sh

redis-check: ## Проверка данных в Redis
	@echo "$(GREEN)Проверка данных в Redis...$(NC)"
	chmod +x check-redis-data.sh && ./check-redis-data.sh

clean: ## Полная очистка (удаление всех контейнеров, образов и данных)
	@echo "$(RED)ВНИМАНИЕ: Это удалит все контейнеры, образы и данные!$(NC)"
	@read -p "Вы уверены? (y/N): " -n 1 -r; \
	if [[ $$REPLY =~ ^[Yy]$$ ]]; then \
		echo ""; \
		echo "$(YELLOW)Очистка...$(NC)"; \
		docker-compose -f $(MICROSERVICES_COMPOSE) down -v --rmi all; \
		docker-compose -f $(SINGLE_COMPOSE) down -v --rmi all; \
		docker-compose -f $(MONITORING_COMPOSE) down -v --rmi all; \
		docker system prune -f; \
		echo "$(GREEN)Очистка завершена$(NC)"; \
	else \
		echo ""; \
		echo "$(YELLOW)Очистка отменена$(NC)"; \
	fi 