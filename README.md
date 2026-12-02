# StockHold

Резервирует товар на время оформления заказа. Показывает физический и доступный остаток, подтверждает, отменяет и освобождает брони. Стек: gRPC, PostgreSQL и Kafka с transactional outbox.

## Быстрый старт

Нужен Docker Compose v2. Скопируйте `.env.example` в `.env` (`Copy-Item .env.example .env` в PowerShell) и задайте случайный `API_KEY`.

```sh
docker compose up --build -d --wait
docker compose exec api /stockholdctl health
docker compose exec api /stockholdctl create-item CAM-01 "Compact camera" 10
docker compose exec api /stockholdctl reserve CAM-01 2 300 checkout-2026-0001
docker compose exec api /stockholdctl get-item CAM-01
```

- gRPC на `127.0.0.1:9090`, Redpanda на `localhost:19092`. PostgreSQL внутри сети Compose.
- API накатывает миграции на старте. `kafka-init` создаёт `stockhold.events.v1`, если топика ещё нет. Три партиции, одна реплика.
- После брони остатки 10 и 8. Повтор `reserve` вернёт тот же `reservation.id` и `replayed: true`, доступный остаток останется 8. Подставьте идентификатор в `docker compose exec api /stockholdctl confirm ID`. После подтверждения оба остатка равны 8.
- `docker compose down` остановит стек и сохранит тома PostgreSQL и Redpanda.

Создание товара, бронь и подтверждение дают три события. На новом брокере их можно прочитать так:

```sh
docker compose exec redpanda rpk topic consume stockhold.events.v1 -n 3 -X brokers=redpanda:9092
```

CLI на хосте берёт `API_KEY` из окружения и по умолчанию подключается к loopback. Запуск через `go run ./cmd/stockholdctl <command>` на Go 1.25+. Для TLS есть `-tls` и `-ca cert.pem`. Контейнер и CI используют Go 1.26.11, её же берите для сборки.

Для запуска сервера напрямую нужны Go 1.25+ и PostgreSQL 16+. Задайте `DATABASE_URL`, `API_KEY` и при необходимости `KAFKA_BROKERS`, затем выполните `go run ./cmd/stockhold`. Без брокера неотправленные события остаются в базе до подключения Kafka.

## Конфигурация

| Переменная | По умолчанию | Что задаёт |
| --- | --- | --- |
| `DATABASE_URL` | Обязательна | Подключение к PostgreSQL |
| `API_KEY` | Обязательна | Общий ключ от 16 символов. Разрешены печатные знаки ASCII, включая пробел |
| `GRPC_LISTEN_ADDR` | `127.0.0.1:9090` | Адрес gRPC |
| `GRPC_PORT`, `KAFKA_PORT` | `9090`, `19092` | Порты на хосте в Compose |
| `KAFKA_BROKERS` | Пусто | Брокеры через запятую. Пустое значение выключает отправку |
| `SWEEP_INTERVAL` | `2s` | Поиск истёкших броней, от `1s` до `1h` |
| `OUTBOX_INTERVAL` | `1s` | Опрос outbox, от `1s` до `1h` |
| `TLS_CERT_FILE`, `TLS_KEY_FILE` | Пусто | Для TLS нужны оба файла |

## Остатки и события

- `on_hand` — физический остаток, `available` — за вычетом активных броней. В базе действует ограничение `0 <= available <= on_hand`. Порядок блокировок и модель остатков описаны в [архитектуре](docs/architecture.ru.md).
- `Reserve` и `Restock` с тем же ключом и параметрами применяются один раз. Повтор возвращает текущее состояние брони или товара.
- Остатки и событие outbox записываются в одной транзакции. В Kafka возможны дубли, потребитель отсекает их по `event_id`. Порядок событий товара задаёт `aggregate_sequence`.
- При недоступной Kafka бронь продолжает работать, очередь растёт. gRPC-проверка смотрит только на PostgreSQL. Для мониторинга outbox используйте `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`.

## gRPC API

| Метод | Что делает |
| --- | --- |
| `CreateItem` / `GetItem` | Создать SKU или посмотреть оба остатка |
| `Restock` | Пополнить остаток с ключом идемпотентности |
| `Reserve` | Поставить бронь на 1–900 секунд с ключом идемпотентности |
| `GetReservation` | Прочитать статус, при необходимости закрыть протухшую бронь |
| `Confirm` / `Cancel` | Завершить бронь в статусе `pending` |
| `Health.Check` | Проверить PostgreSQL, ключ не нужен |

Для товарных операций и броней передавайте `x-api-key` в метаданных gRPC. Название товара занимает 1–120 байт UTF-8 без нулевого символа. Лимит RPC 10 секунд, более короткий дедлайн клиента учитывается. Типовые коды ошибок: `InvalidArgument`, `NotFound`, `AlreadyExists`, `FailedPrecondition`, `Aborted`.

Контракт лежит в [stockhold.proto](api/stockhold/v1/stockhold.proto). Для обычной сборки хватает Go-кода из `gen/stockhold/v1`. При изменении контракта поставьте `protoc`, `protoc-gen-go` и `protoc-gen-go-grpc` и пересоберите из корня:

```sh
protoc -I . --go_out=. --go_opt=module=stockhold \
  --go-grpc_out=. --go-grpc_opt=module=stockhold \
  api/stockhold/v1/stockhold.proto
```

## Тесты и smoke

```sh
go test ./...
go vet ./...
```

Для интеграционных тестов задайте `TEST_DATABASE_URL`. Имя отдельной базы должно заканчиваться на `_test`, учётке нужно право `CREATE`. Каждый сценарий создаёт и удаляет свою схему. В CI тесты PostgreSQL идут с детектором гонок.

Проверяем конкурентные брони, повторы с одним ключом, переходы статусов, блокировки при истечении срока, gRPC-контракт, запись событий, ретраи и возврат просроченной аренды outbox.

- Kafka: создайте топик заранее, задайте `TEST_KAFKA_BROKERS=127.0.0.1:19092` и выполните `go test -run '^TestKafkaDelivery$' ./internal/stockhold`.
- Smoke: `bash scripts/smoke-compose.sh` (Bash, Docker Compose, `jq`, `openssl`, `timeout`). Тот же сценарий, что в CI: сборка без кэша, gRPC, создание топика, отказы PostgreSQL и Kafka, сохранность данных и чтение событий после перезапуска. Удаляются только временные тома проверочного проекта.

## Ограничения

- Оплата и внешний склад остаются на стороне клиента. Завершённые брони и ключи идемпотентности хранятся бессрочно.
- Compose рассчитан на локальную работу: общий ключ, локальные учётки, одна реплика брокера.
- Для внешнего запуска нужны TLS, управление ключами, бэкапы, мониторинг outbox и заранее созданный топик Kafka.
- Kafka подключается по TCP без аутентификации. Для TLS или SASL нужна доработка транспорта.
