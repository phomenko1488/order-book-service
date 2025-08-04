# Исправление проблемы с аргументами командной строки

## Проблема
В Dockerfile использовался ENTRYPOINT, который переопределял команды из Docker Compose:
```dockerfile
ENTRYPOINT ["sh", "-c", "java $JAVA_OPTS -jar app.jar"]
```

Это приводило к ошибке:
```
Ошибка: Необходимо указать название биржи в качестве аргумента
```

## Решение
1. Изменили Dockerfile:
```dockerfile
ENTRYPOINT ["java", "-jar", "app.jar"]
```

2. Обновили команды в Docker Compose (теперь передаем только аргументы):
```yaml
command: ["MEXC"]
```

## Как это работает
- ENTRYPOINT в Dockerfile устанавливает базовую команду: `java -jar app.jar`
- Docker Compose добавляет аргументы к этой команде: `java -jar app.jar MEXC`
- Итоговая команда: `java -jar app.jar MEXC`

## Исправленные файлы
1. `docker-compose.microservices-fixed.yml` - исправленная версия для всех бирж
2. `docker-compose.single.yml` - исправленная версия для тестирования одной биржи
3. `Makefile` - обновлен для использования исправленного файла

## Использование
```bash
# Использование исправленного файла
docker-compose -f docker-compose.microservices-fixed.yml up -d

# Или через Makefile
make build && make start

# Тестирование одной биржи
EXCHANGE=KUCOIN docker-compose -f docker-compose.single.yml up -d
```

## Дополнительные улучшения
- Добавлены health checks для Redis
- Все сервисы теперь ждут готовности Redis перед запуском
- Убрана устаревшая версия из Docker Compose файлов 