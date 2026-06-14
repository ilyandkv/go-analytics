# Переменные проекта
PROJECT_NAME=go-analytics
API_CONTAINER=analytics-api
CONSUMER_CONTAINER=analytics-consumer

.PHONY: help get fmt lint test cover proto api consumer run-consumer up down restart logs logs-api logs-consumer shell-api shell-consumer clean

# ==============================================================================
# Разработка и тестирование
# ==============================================================================

# Скачивание недостающих пакетов и очистка неиспользуемых
get:
	@go mod tidy

# Форматирование исходного кода стандартным инструментом gofmt
fmt:
	@gofmt -s -w .

# Статический анализ кода с помощью инструмента golangci-lint
lint:
	@golangci-lint run ./...

# Запуск встроенных модульных тестов.
# Флаг -race активирует детектор состояний гонки (race conditions), что критически важно в высоконагруженных системах.
# Флаг -count=1 принудительно отключает кеширование для уверенности в чистоте проверки.
test:
	@go test -race -count=1 ./...

# Запуск тестов с генерацией отчета о покрытии кода (Coverage).
# Сразу после прогона генерируется и открывается наглядная HTML-сводка.
cover:
	@go test -race -count=1 -coverprofile=coverage.out ./...
	@go tool cover -html=coverage.out -o coverage.html
	@echo "Coverage report: coverage.html"

# Перекомпиляция структур Protobuf
proto:
	@protoc --go_out=. api/proto/event.proto

# ==============================================================================
# Локальный запуск сервисов (без Docker, напрямую на хосте)
# ==============================================================================

# Локальный запуск API-сервера приема событий.
api:
ifeq ($(OS),Windows_NT)
	@powershell -NoProfile -Command "$$env:PORT=8080; $$env:KAFKA_BROKERS='127.0.0.1:9094'; $$env:KAFKA_TOPIC='analytics_events'; go run ./cmd/api/main.go"
else
	@PORT=8080 KAFKA_BROKERS=127.0.0.1:9094 KAFKA_TOPIC=analytics_events go run ./cmd/api/main.go
endif

# Локальный запуск фонового обработчика очереди (Consumer).
# Для бесперебойной работы приложения требуются запущенные и настроенные брокер Kafka (локально на порту 9094) и СУБД ClickHouse (порт 9000).
consumer:
ifeq ($(OS),Windows_NT)
	@powershell -NoProfile -Command "$$env:KAFKA_BROKERS='127.0.0.1:9094'; $$env:KAFKA_TOPIC='analytics_events'; $$env:CLICKHOUSE_HOST='127.0.0.1'; $$env:CLICKHOUSE_PORT='9000'; go run ./cmd/consumer/main.go"
else
	@KAFKA_BROKERS=127.0.0.1:9094 KAFKA_TOPIC=analytics_events CLICKHOUSE_HOST=127.0.0.1 CLICKHOUSE_PORT=9000 go run ./cmd/consumer/main.go
endif

# Запуск обработчика с переданной системной переменной APP_ROLE
run-consumer:
	ENV=local KAFKA_BROKERS=localhost:9094 CLICKHOUSE_HOST=localhost CLICKHOUSE_PORT=9000 APP_ROLE=consumer go run ./cmd/consumer/main.go

# ==============================================================================
# Управление инфраструктурой (инструментарий Docker Compose)
# ==============================================================================

# Полноценное развертывание всей инфраструктуры вместе с сервисами в фоновом режиме
up:
	docker compose up --build -d

# Остановка и демонтаж всех задействованных контейнеров системы
down:
	docker compose down

# Бесшовный перезапуск инфраструктуры (полезно при пересборке образов или внесении изменений в код)
restart:
	docker compose restart

# Трансляция агрегированных логов всех инфраструктурных единиц (Kafka, ClickHouse, Tempo, API и др.)
logs:
	docker compose logs -f

# Трансляция логов, сгенерированных исключительно инстансами API
logs-api:
	docker compose logs -f $(API_CONTAINER)

# Трансляция логов, сгенерированных исключительно инстансами Consumer
logs-consumer:
	docker compose logs -f $(CONSUMER_CONTAINER)

# ==============================================================================
# Технические утилиты
# ==============================================================================

# Принудительное подключение к консоли запущенного контейнера API
shell-api:
	docker exec -it $(API_CONTAINER) sh

# Принудительное подключение к консоли запущенного контейнера Consumer
shell-consumer:
	docker exec -it $(CONSUMER_CONTAINER) sh

# Тотальная очистка окружения Docker, включая все "повисшие" образы и отработанные стадии сборок
clean:
	docker system prune -f
	docker image prune -f

# ==============================================================================
# Справка
# ==============================================================================

# Доступные для исполнения команды и их базовые описания
help:
	@echo "Доступные команды для разработчика:"
	@echo "  make test           - Запустить все unit-тесты (включая детектор гонок данных)"
	@echo "  make cover          - Сгенерировать и открыть браузерный HTML-отчет о покрытии кода тестами"
	@echo "  make lint           - Провести статический анализ исходного программного кода"
	@echo "  make fmt            - Отформатировать исходный код стандартным инструментарием gofmt"
	@echo "  make proto          - Сгенерировать транспортные структуры из файлов формата Protobuf"
	@echo "  make api            - Изолированно запустить API-сервер локально"
	@echo "  make consumer       - Изолированно запустить асинхронный воркер локально"
	@echo "  make run-consumer   - Изолированно запустить асинхронный воркер (альтернативная команда)"
	@echo "  make up             - Поднять и связать всю инфраструктуру через контейнеры в Docker Compose"
	@echo "  make down           - Выполнить остановку и удаление всей используемой инфраструктуры"
	@echo "  make restart        - Инициировать перезапуск контейнеров проекта"
	@echo "  make logs           - Отслеживать объединенный поток логов от всех служб"
	@echo "  make logs-api       - Отслеживать поток логов исключительно от API-сервера"
	@echo "  make logs-consumer  - Отслеживать поток логов исключительно от Consumer-воркера"
	@echo "  make shell-api      - Войти в интерактивную среду выполнения запущенного контейнера API"
	@echo "  make shell-consumer - Войти в интерактивную среду выполнения запущенного контейнера Consumer"
	@echo "  make clean          - Выполнить базовую освобождающую очистку системы сборки Docker"