# TripGO

TripGo — MVP сервиса такси. Пассажир выбирает водителя и создаёт поездку. Пока поездка активна, устройство водителя шлёт координаты, чтобы потом можно было посмотреть маршрут. В конце водитель завершает поездку.

## Запуск

Запустить проект можно одним из двух способов. Для обоих случаев нужна установленная утилита `tripgoctl`.

Обычный запуск:

```bash
make run
```

Запуск с помощью docker:

```bash
make docker-build
make docker-run
```

Вес собираемого образа: 4.68MB.

## Переменные env

```bash
HTTP_ADDR=:8080
LOG_LEVEL=info
SHUTDOWN_TIMEOUT=10s
DATABASE_URL=postgres://tripgo:tripgo@localhost:23032/tripgo?sslmode=disable
DATABASE_MAX_CONNS=10
DATABASE_MIN_CONNS=2
DATABASE_MAX_CONN_LIFETIME=30m
DATABASE_CONNECT_TIMEOUT=5s
DATABASE_QUERY_TIMEOUT=3s
DATABASE_IDEMPOTENCY_TTL=24h
OTEL_SERVICE_NAME=trip-service
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:23318
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
OTEL_RESOURCE_ATTRIBUTES=service.namespace=tripgo,deployment.environment=local
OTEL_TRACES_SAMPLER=parentbased_always_on
OTEL_EXPORTER_OTLP_TIMEOUT=10000
OTEL_BSP_SCHEDULE_DELAY=5000
OTEL_BSP_EXPORT_TIMEOUT=30000
OTEL_METRIC_EXPORT_INTERVAL=60000
HTTP_READ_HEADER_TIMEOUT=2s
HTTP_READ_TIMEOUT=5s
HTTP_WRITE_TIMEOUT=10s
HTTP_IDLE_TIMEOUT=30s
POSITION_CHECK_INTERVAL=30s
POSITION_STALE_AFTER=60s
POSITION_SCAN_BATCH_SIZE=100
POSITION_WORKERS=4
POSITION_QUEUE_SIZE=100
PUSH_HTTP_URL=http://localhost:23809
PUSH_REQUEST_TIMEOUT=1s
GRPC_ADDR=:9091
PUSH_GRPC_ADDR=localhost:24905
BROKER_BROKERS=localhost:24092
TRIP_EVENTS_TOPIC=trip.events.v1
TRIP_COMMANDS_TOPIC=trip.commands.v1
TRIP_COMMANDS_DLQ_TOPIC=trip.commands.v1.dlq
CONSUMER_GROUP=trip-service
```

## Тестирование

```bash
make test
```

## Сделано

**ЛР1:**

- Создана структура репозитория
- Сделана конфигурация из окружения
- Поднят HTTP-сервер на net/http с роутером chi
- Сгенерирован код по OpenAPI
- Написаны миграции
- Подключен PostgreSQL через pgxpool
- Реализован репозитории на pgx + squirrel
- Реализован менеджер транзакций
- Реализовать три ручки по контракту + служебные ручки
- Реализована идемпотентноть (\*)
- Написан Dockerfile с запуском рядом с БД (\*)

**ЛР2:**

- Код разложен по слоям
- Введены доменные модели и ошибки
- Введены интерфейсы
- Сделан единый маппинг ошибок
- Настроен линтер
- Написаны юнит тесты с моками и интеграционные тесты
- Подключена телеметрия
- Реализовано мутационное тестирование (\*)

**ЛР3:**

- Добавлена колонка last_position_at в trips и таблица trip_positions в БД
- Реализованя ручки на сохранения координаты и получения маршрута
- Реализована фоновая горутина с тикером, которая на каждом тике забирает эту выборку и ставит поездки в очередь (сканнер)
- Добавлена ограниченная очередь
- Добавлено фиксированное число воркеров, дедупликация, отмена по пришедшей координате (воркер)
- Реализован гейтвей в Push Service по HTTP, за интерфейсом, с таймаутом
- Добавлены метрики пула и проверок
- Добавлены новые тесты на конкурентность
- Реализована выборка батчами вместо одного запроса на все поездки (\*)
- Реализована приоритетная очередь вместо FIFO-канала (\*)

**ЛР4:**

- Описан proto сервиса поездок
- Поднять gRPC-сервер рядом с HTTP над одним usecase
- Гейтвей Push Service переведен с HTTP на gRPC
- Добавлена публикация TripCompletedEvent в trip.events.v1 при завершении поездки
- Добавлено потребление CreateTripCommand из trip.commands.v1 и создавание по нему поездки идемпотентно
- Реализован DLQ для необрабатываемых сообщений
- Добавлены новые метрики
- Добавлены новые тесты на конкурентность
- Добавлена сквозная трассировка через gRPC и Kafka (\*)
- Реализована подписка на координаты поездки (\*)

## gRPC и Kafka

### gRPC методы

Сервис TripService доступен по `GRPC_ADDR`. HTTP API продолжает работать, оба транспорта используют одни usecase.

| Метод                                                                     | Назначение                        |
| ------------------------------------------------------------------------- | --------------------------------- |
| `CreateTrip(CreateTripRequest) returns (Trip)`                            | Создать поездку                   |
| `GetTrip(GetTripRequest) returns (Trip)`                                  | Получить поездку                  |
| `FinishTrip(FinishTripRequest) returns (Trip)`                            | Завершить поездку                 |
| `AddPosition(AddPositionRequest) returns (Position)`                      | Сохранить координату              |
| `ListPositions(ListPositionsRequest) returns (ListPositionsResponse)`     | Получить маршрут поездки          |
| `WatchTripPositions(WatchTripPositionsRequest) returns (stream Position)` | Получать новые координаты потоком |

`WatchTripPositions` отправляет каждую сохраненную координату всем активным
подписчикам поездки. Поток закрывается после завершения поездки или остановки
сервиса. Если буфер конкретного подписчика переполнен, то его соединение
завершается со статусом `RESOURCE_EXHAUSTED`.

Для сквозной трассировки сервис передает W3C TraceContext в gRPC metadata и в
Kafka headers (`traceparent`/`tracestate`). Kafka producer создает span
`publish`, а consumer продолжает trace из заголовков входного сообщения.

### gRPC ошибки

| Причина                                         | gRPC status           |
| ----------------------------------------------- | --------------------- |
| Невалидный запрос или доменная ошибка валидации | `INVALID_ARGUMENT`    |
| Поездка не найдена (`ErrTripNotFound`)          | `NOT_FOUND`           |
| Поездка уже завершена (`ErrTripCompleted`)      | `FAILED_PRECONDITION` |
| Водитель уже занят (`ErrDriverBusy`)            | `ALREADY_EXISTS`      |
| Любая другая внутренняя ошибка                  | `INTERNAL`            |

Для `INTERNAL` клиент получает общее сообщение без деталей исходной ошибки.

### Kafka-топики

Топики и брокеры настраиваются переменными `BROKER_BROKERS`,
`TRIP_EVENTS_TOPIC`, `TRIP_COMMANDS_TOPIC`, `TRIP_COMMANDS_DLQ_TOPIC` и
`CONSUMER_GROUP`.

| Топик                  | Направление и сообщение                                                            | Ключ                                                              | Заголовки                                                                                                                                   |
| ---------------------- | ---------------------------------------------------------------------------------- | ----------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `trip.events.v1`       | Сервис публикует JSON `TripCompletedEvent` после завершения поездки                | `trip_id`                                                         | `event_type: trip.completed`, `event_id`, `content-type: application/json`                                                                  |
| `trip.commands.v1`     | Сервис читает JSON `CreateTripCommand`; consumer group по умолчанию `trip-service` | `driver_id` - сохраняет порядок команд одного водителя в партиции | Входное сообщение может содержать `content-type: application/json`; валидируется JSON-тело                                                  |
| `trip.commands.v1.dlq` | Сервис публикует исходные команды, которые не удалось обработать                   | Исходный ключ, обычно `driver_id`                                 | Исходные заголовки плюс `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

### Обработка ошибок consumer

Consumer коммитит offset вручную только после успешной обработки команды, обнаружения повтора или успешной отправки исходного сообщения в DLQ. `command_id` и новая поездка записываются атомарно в одной транзакции. Поэтому повторная доставка уже обработанной команды не создает вторую поездку.

Если JSON, обязательные поля, UUID, время или бизнес-валидация неверны либо usecase возвращает ошибку, то команда направляется в DLQ. Consumer не повторяет создание поездки, повторяется только отправка в DLQ с паузой, пока она не завершится или не будет отменен контекст consumer. После подтвержденной публикации в DLQ offset коммитится, чтобы ошибочная команда не останавливала партицию. Если DLQ недоступен до остановки consumer, то offset исходной команды не коммитится. После перезапуска сообщение может быть доставлено повторно. Если публикация в DLQ прошла, но commit offset не удался, consumer повторяет подтверждение с паузой, не останавливая HTTP/gRPC и не переходя к следующей команде этой партиции. После восстановления брокера подтверждение повторится. Если сервис остановить до успешного commit, исходная команда может быть доставлена повторно и в DLQ появится дубликат.

### Где может потеряться событие

При завершении поездки сначала коммитится изменение в PostgreSQL, и только после этого сервис публикует `TripCompletedEvent` в Kafka. Эти действия не объединены транзакцией, значит если процесс упадет или Kafka окажется недоступна после коммита поездки, то поездка останется завершенной, а событие может не попасть в `trip.events.v1`. Ошибка публикации логируется и учитывается как `tripgo.events.published{result="error"}`, но это не отменяет завершение поездки и не возвращается клиенту как ошибка. Автоматического повтора публикации нет.

## Решения

Используется уровень изоляции Read Committed, так как он дает хорошую производительность и обеспечивает защиту на уровне СУБД.

Менеджер транзакций реализован через замыкание и контекст, что позволяет управлять границами транзакциями, не завися от конкретных библиотек работы с БД.

Запрет двух активных поездок у одного водителя реализован на уровне СУБД с помощью частичного уникального индекса.

Доменные ошибки переводятся в HTTP и gRPC-ответы в соответствующих транспортных слоях. Неизвестные ошибки дают 500 или `INTERNAL` без деталей, а причина остается в логах.

HTTP-таймауты вынесены в конфиг с дефолтами и проверкой на положительное значение.

Цепочка middleware: `Recover → Tracing → Logging → Metrics → роутер`, recover ловит панику, логирует ее со стектрейсом и отдаёт 500 internal_error, процесс при этом не падает.

## Архитектура

```text
cmd/
  service/main.go             читает конфиг, собирает контейнер, запускает, ждёт сигнала
internal/
  config/                     разбор и валидация env
  consumer/
  container/                  создаёт все зависимости и связывает их между собой
  domain/                     доменные правила, ничего не знает про инфраструктуру
    trip/                     поездка: статусы и переходы, правила, ошибки домена
  model/                      структуры, которые ходят между слоями
  positionstream/             подписка на координаты поездки
  usecase/
    trip/
      create/                 usecase.go, contract.go, usecase_test.go, mocks_test.go
      get/
      finish/
  grpc/                       транспорт, пакет на ручку, server.go, contract.go
    trip/
      create/                 handler.go, contract.go, convert.go, mocks_test.go
      get/
      watch/
    trip/
      create/                 handler.go, contract.go, convert.go, mocks_test.go
      get/
      finish/
    domainerror/              маппинг доменной ошибки в gRPC-ответ, одно место
    middleware/
  http/                       транспорт, пакет на ручку, server.go, contract.go
    positions/
      create/                 handler.go, contract.go, convert.go, mocks_test.go
      get/
    trip/
      create/                 handler.go, contract.go, convert.go, mocks_test.go
      get/
      finish/
    domainerror/              маппинг доменной ошибки в HTTP-ответ, одно место
    middleware/
  repository/
    trip/                     repo.go, save.go, fetch.go, convert.go, contract.go
  infra/
    postgres/                 пул pgx
      transaction/            менеджер транзакций
    telemetry/                инициализация OpenTelemetry и slog
    kafka/                    продюсер
  generated/                  сгенерированный по OpenAPI код
  worker/
    positions/                сканер, очередь и воркеры
  gateway/
    push/                     гейтвей в Push Service
migrations/
```

Зависимости:

```text
           импорты (код)                   вызовы (запрос)

      container (собирает всё)              HTTP-запрос
      │          │          │                   │
      ▼          ▼          ▼                   ▼
    http ──▶ usecase ──▶ domain ◀── repository    http → usecase → repository → БД
      │                    ▲                │
      └────────────────────┴────────────────┘
           (все импорты ведут к domain)
```

Интерфейсы объявлены в contract.go своего пакета, неэкспортируемые. При таком подходе реализация не зависит от потребителя - все идет к домену.

## Опрос устаревших поездок

Схема «сканер → очередь → воркеры → Push Service»

Фоновый сканер раз в `POSITION_CHECK_INTERVAL` выбирает из PostgreSQL активные поездки, у которых давно не было координат, страницами по `POSITION_SCAN_BATCH_SIZE` строк с keyset-пагинацией. За тик он обходит страницы до конца или до заполнения очереди; число прочитанных за тик строк отражается метрикой `tripgo.stale_scan.rows`. Если очередь заполнилась посреди уже полученной страницы, оставшиеся строки этой страницы учитываются как `dropped`, а следующие страницы в этом тике не запрашиваются. Список передается в приоритетную ограниченную очередь, где раньше обрабатываются поездки с более старой последней координатой. При переполнении более старая поездка вытесняет самую свежую из ожидающих, иначе новая задача отбрасывается. `POSITION_WORKERS` воркеров отправляют `REQUEST_POSITION` в Push Service. Повторная постановка одной поездки подавляется, а координата, сохраненная до обработки задачи, отменяет queued push, HTTP-обработчик координат не ждет Push Service.

## Дополнительно

Реализована идемпотентность по заголовку Idempotency-Key. Ключ действует 24 часа с момента сохранения. Просроченные записи удаляются при следующем успешном создании поездки с ключом, а истекший ключ можно использовать повторно.

Написан Dockerfile с многостадийной сборкой и запуском сервиса в окружении рядом с PostgreSQL с помощью команд из Makefile.

Реализовано мутационное тестирование пакетов internal/domain и internal/usecase.

Реализована выборка батчами вместо одного запроса на все поездки.

Реализована приоритетная очередь вместо FIFO-канала.
