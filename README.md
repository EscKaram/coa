# ДЗ 6. Smart Warehouse: Event-Driven State Management with Cassandra

Состояние склада, построенное по потоку событий. **WMS Service** принимает складские операции по HTTP (и генерирует фоновый поток), публикует их в Kafka в формате Avro со схемами в Schema Registry. **Consumer Service** читает топик в группе `warehouse-state-consumer` и поддерживает в кластере **Cassandra** из трёх нод денормализованные таблицы остатков, заказы и историю: идемпотентно, атомарно по всем таблицам, с защитой от событий вне порядка, с Dead Letter Queue и метриками в Prometheus / Grafana.

Условие задания: [`docs/hw6-assignment.md`](docs/hw6-assignment.md). ДЗ 1–5 лежат в ветках [`hw1`](../../tree/hw1) … [`hw5`](../../tree/hw5).

**Стек:** Python 3.12, FastAPI, `confluent-kafka` (librdkafka), `fastavro`, `cassandra-driver`, `prometheus-client`; Apache Kafka 3.9.1 (KRaft), Confluent Schema Registry 7.9.1, Cassandra 5.0.9 (3 ноды), Prometheus 3.16, Grafana 11.6.

```
                        HTTP POST /api/v1/events
                                   │
                    ┌──────────────▼──────────────┐
                    │         WMS Service         │  валидация (Pydantic + схема Avro),
                    │ producer: acks=all,         │  генератор операций (5 событий/с)
                    │ idempotence                 │
                    └──────────────┬──────────────┘
          key = product_id / order_id │ Avro, Confluent wire format
       ┌──────────────────────────────▼─────────────┐      ┌───────────────────────────┐
       │ Kafka: warehouse-events (3 партиции)       │◀────▶│ Schema Registry           │
       │        warehouse-events-dlq (1 партиция)   │      │ 8 subjects (TopicRecord-  │
       └───────┬──────────────────────────▲─────────┘      │ NameStrategy), BACKWARD;  │
               │ group warehouse-state-   │ DLQ (JSON)     │ ProductReceived v1, v2    │
               │ consumer                 │                └─────────────▲─────────────┘
       ┌───────▼──────────────────────────┴─────────┐                    │ writer schema по id
       │ Consumer Service                           ├────────────────────┘
       │ слияние партиций по времени → decode →     │
       │ проверка → чтение QUORUM → apply →         │──── /metrics, /health :8080
       │ logged batch QUORUM → commit offset        │
       └───────┬────────────────────────────────────┘
               │ CQL, QUORUM / QUORUM
       ┌───────▼────────────────────────────────────┐      ┌──────────────┐   ┌─────────┐
       │ Cassandra: cassandra-1, -2, -3 (dc1)       │      │  Prometheus  │──▶│ Grafana │
       │ keyspace warehouse, NetworkTopology RF=3   │      │  + alerts    │   │         │
       └────────────────────────────────────────────┘      └──────▲───────┘   └─────────┘
                                                                  │ consumer_lag, когда consumer
                                                    consumer-lag-exporter     остановлен
```

---

## 1. Быстрый старт

Нужен только Docker (Compose v2). Порты на хосте: 3000, 8000, 8080, 8081, 9042, 9090, 9092. Compose создаёт сеть `172.28.60.0/24` (у нод Cassandra постоянные адреса, см. п. 8); если подсеть занята, поменяйте её в конце `docker-compose.yml`.

```bash
docker compose up --build        # или make up: то же в фоне, с ожиданием healthcheck
```

Порядок запуска (`depends_on` + healthcheck, без ручных шагов; с нуля ~80 с при скачанных образах):

1. `kafka` → `schema-registry` → `warehouse-init` (однократно): топики `warehouse-events`, `warehouse-events-dlq`, регистрация схем, BACKWARD для каждого subject.
2. `cassandra-1` → `cassandra-2` → `cassandra-3` (по очереди, см. п. 8) → `cassandra-migrations` (однократно): keyspace и таблицы из `consumer-service/migrations`.
3. `warehouse-consumer`, `consumer-lag-exporter` → `wms-service` (генератор стартует сразу) → `prometheus`, `grafana`.

| Что | Адрес | Доступ |
|---|---|---|
| Grafana, дашборд «Smart Warehouse — consumer» | http://localhost:3000 | анонимный просмотр; admin / admin |
| WMS API, Swagger UI | http://localhost:8000, http://localhost:8000/docs | — |
| Consumer: метрики и health | http://localhost:8080/metrics, http://localhost:8080/health | — |
| Prometheus, алерты | http://localhost:9090, http://localhost:9090/alerts | — |
| Schema Registry | http://localhost:8081 | — |
| Kafka с хоста | `localhost:9092` | — |
| Cassandra (cassandra-1) | `localhost:9042`, `make cqlsh` | — |

Учётные данные — только для локального запуска.

```bash
curl -s -X POST localhost:8000/api/v1/events -H 'Content-Type: application/json' -d '{
  "event_type": "PRODUCT_RECEIVED", "product_id": "DEMO-SKU", "zone_id": "ZONE-A",
  "quantity": 100, "supplier_id": "SUP-001"}'
# {"event_id":"6a096bac-…","event_type":"PRODUCT_RECEIVED","timestamp":"2026-12-10T16:52:59.528649Z",
#  "topic":"warehouse-events","partition":1,"offset":750,"key":"DEMO-SKU",
#  "schema_subject":"warehouse-events-warehouse.events.ProductReceived","schema_version":2,"schema_id":6}

make cqlsh   # или: docker exec -it cassandra-1 cqlsh
```
```sql
SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'DEMO-SKU' AND zone_id = 'ZONE-A';
SELECT event_type, outcome, available_delta, available_after, supplier_id, schema_version
  FROM warehouse.event_history_by_product WHERE product_id = 'DEMO-SKU';
```

Необязательные поля запроса: `event_id` (иначе генерируется; повтор с тем же id — дубликат), `timestamp` (иначе текущее время; без часового пояса — UTC), `schema_version` (иначе последняя). Генератор: `GET /api/v1/generator`, `POST /api/v1/generator/stop`, `POST /api/v1/generator/start`; при запуске отключается переменной `GENERATOR_ENABLED=false`.

### Тесты

| Команда | Что проверяет | Время |
|---|---|---|
| `make test` | 82 теста: 43 модульных (логика обработки, декодирование v1/v2, слияние партиций) и 39 интеграционных — п. 1–7, 9, 10 и сценарии 1–5, 7 (шаги 1–5), 8 | ~25 с на работающей системе |
| `make test-cluster` | п. 8, сценарий 6: останавливает `cassandra-2`, затем `cassandra-3`, запускает обратно; 7 тестов | ~1 мин |
| `make test-lag` | п. 1 и 9, сценарий 7 (шаги 6–8): останавливает consumer, ждёт алерт, запускает; 2 теста | ~40 с |
| `make cl-demo` | п. 8: таблица ONE / QUORUM / ALL при 3, 2 и 1 живой ноде | ~30 с |
| `make unit` | только модульные тесты, без Kafka и Cassandra | ~1 с |

Тесты выполняются в контейнере `tests` (профиль `test`) в сети compose; на хосте нужны только Docker и `make`. Без `make`: `docker compose --profile test run --rm --build tests`. Каждый тест работает со своими товарами и зонами (суффикс из uuid), поэтому тесты не мешают друг другу, генератору и повторному запуску. `make test-cluster` и `make test-lag` запускают остановленные контейнеры обратно, даже если тест упал.

Остановка: `docker compose down`, с удалением данных: `make reset` (`docker compose down -v`).

---

## 2. Структура

```
.
├── docker-compose.yml                  # 12 сервисов + tests (профиль test)
├── Makefile                            # up, down, reset, test, test-cluster, test-lag, cl-demo, cqlsh, nodetool, dlq
├── schemas/*.v{N}.avsc                 # схемы Avro: 8 типов событий, ProductReceived — v1 и v2 (п. 10)
├── common/whcommon/                    # общее для WMS и consumer: каталог схем, JSON-логи
├── wms-service/app/
│   ├── main.py                         # HTTP API: POST /api/v1/events, GET /api/v1/schemas, генератор, /health
│   ├── models.py                       # модели запросов (Pydantic), ключ партиционирования
│   ├── publisher.py                    # сериализация Avro (Confluent wire format), producer acks=all
│   ├── generator.py                    # фоновый поток допустимых операций
│   └── bootstrap.py                    # warehouse-init: топики, регистрация схем, BACKWARD
├── consumer-service/
│   ├── migrations/V00{1..6}__*.cql     # keyspace RF=3, таблицы, справочник зон, supplier_id (п. 2, 10)
│   └── app/
│       ├── main.py                     # запуск: Cassandra, consumer, HTTP, монитор health и лага
│       ├── consumer.py                 # цикл: commit после записи, DLQ, повторы при временных ошибках (п. 1, 7)
│       ├── merger.py                   # порядок между партициями: слияние по CreateTime (п. 6)
│       ├── decoder.py, registry.py     # Avro: writer schema из Schema Registry, reader — последняя локальная
│       ├── events.py                   # разбор версий схем и проверка полей (п. 3, 10)
│       ├── processor.py                # чистая логика: событие + состояние → план записи (п. 3–6)
│       ├── repository.py               # Cassandra: чтения QUORUM, logged batch QUORUM (п. 5, 8)
│       ├── dlq.py, errors.py           # формат DLQ и коды ошибок (п. 7)
│       ├── metrics.py, lag.py          # метрики Prometheus, consumer_lag (п. 9)
│       ├── lag_exporter.py             # отдельный процесс: лаг виден, когда consumer остановлен
│       └── migrate.py                  # cassandra-migrations: применяет V*.cql по порядку, с контрольными суммами
├── prometheus/{prometheus,alerts}.yml  # сбор раз в 5 с, 5 правил алертов
├── grafana/
│   ├── dashboards/warehouse.json       # дашборд (15 панелей)
│   ├── generate_dashboard.py           # генератор этого JSON
│   └── provisioning/                   # источник данных и дашборд при старте
├── scripts/consistency-levels.sh       # make cl-demo
├── tests/                              # pytest: unit/ и интеграционные test_01 … test_10
└── docs/hw6-assignment.md              # условие
```

---

## 3. Пункты задания

### П. 1. Consumer (1 балл)

- Группа `warehouse-state-consumer`, топик `warehouse-events`. `enable.auto.commit=false`, `enable.auto.offset.store=false`, `auto.offset.reset=earliest`, `isolation.level=read_committed`.
- **At-least-once:** offset сообщения коммитится синхронно (`commit(message, asynchronous=False)`) только после того, как logged batch записан в Cassandra (или событие подтверждено в DLQ). Сбой между записью и commit приводит к повторной доставке, которую отсекает идемпотентность (п. 4).
- **Рестарт:** после перезапуска группа продолжает с закоммиченного offset; в логе `partitions assigned` видны закоммиченные offset и границы партиций. Проверка — `make test-lag`: за время остановки offset группы не меняются, после запуска ни одно уже обработанное событие не приходит повторно (`DUPLICATE = 0`).
- **Временные ошибки** (Cassandra, Schema Registry, отправка в DLQ) не приводят ни к потере события, ни к DLQ: offset не коммитится, сообщение остаётся первым в очереди своей партиции и обрабатывается снова через паузу 200 мс … 5 с (растёт экспоненциально). Consumer остаётся в группе.
- **Лог** каждого события — JSON с `event_id`, `event_type`, `topic`, `partition`, `offset`, `outcome`, `schema_version`, `duration_us`:

```json
{"ts": "2026-12-10T16:53:00.941Z", "level": "INFO", "logger": "consumer.loop", "msg": "event processed",
 "event_id": "58bd55a7-3b25-4eb3-a091-071728a8f3c9", "event_type": "INVENTORY_COUNTED", "topic": "warehouse-events",
 "partition": 1, "offset": 752, "outcome": "APPLIED", "schema_version": 1, "detail": null, "duration_us": 12003}
```

Ключи сообщений: `product_id` для товарных событий, `order_id` для `ORDER_*` (у `ORDER_COMPLETED` нет товара; создание и завершение заказа попадают в одну партицию). Event type и event_id также передаются в заголовках сообщения.

### П. 2. Модель данных (1 балл)

Таблицы спроектированы от запросов (query-first); одни и те же остатки хранятся в трёх таблицах, каждая отвечает на свой запрос одним чтением одной партиции. CQL с комментариями — `consumer-service/migrations/`.

| Таблица | Запрос | Partition key | Clustering key | Почему так |
|---|---|---|---|---|
| `inventory_by_product_zone` | остаток товара в зоне | `(product_id, zone_id)` | — | точечное чтение маленькой партиции; основная строка остатка: consumer читает её перед обработкой, `last_event_id` / `last_event_ts` — версия строки (п. 4, 6) |
| `inventory_by_product` | все зоны товара + итог | `product_id` | `zone_id ASC` | все зоны товара в одной партиции; итог `total_available`, `total_reserved` — **static**-колонки: хранятся раз на партицию, отдельная таблица агрегатов не нужна |
| `inventory_by_zone` | все товары зоны + заполненность | `zone_id` | `product_id ASC` | то же для зоны; static-итог зоны используется для проверки вместимости без чтения всей партиции |
| `orders` | заказ по `order_id` | `order_id` | — | позиции хранятся в строке (`list<frozen<order_item>>`): `ORDER_COMPLETED` читает заказ одним запросом |
| `processed_events` | обработано ли событие | `event_id` | — | точечная проверка дубликата; TTL 14 дней (вдвое больше retention топика — старше Kafka не доставит) |
| `event_history_by_product` | история товара, новые первыми | `product_id` | `event_ts DESC, event_id, zone_id` | одна строка — изменение одной строки остатка одним событием; `event_id`, `zone_id` делают ключ уникальным (перемещение даёт две строки) |
| `zones` | вместимость зоны | `zone_id` | — | маленький справочник: consumer держит его в памяти, перечитывает раз в 30 с |

Запросы из задания:

```sql
SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';
SELECT * FROM warehouse.inventory_by_product WHERE product_id = 'SKU-001';   -- total_available в каждой строке
SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = 'ZONE-A';
SELECT * FROM warehouse.event_history_by_product WHERE product_id = 'SKU-001';
```

Ни один запрос не требует `ALLOW FILTERING` или вторичных индексов. Количества — `bigint`.

### П. 3. Обработка событий (1 балл)

Обработка разделена на ввод-вывод (`consumer.py`, `repository.py`) и чистую функцию `processor.apply(event, snapshot) → plan`: одно и то же событие на одном и том же состоянии всегда даёт один и тот же план. План содержит **абсолютные** новые значения (не приращения), поэтому его повторная запись ничего не меняет.

| Событие | Изменение |
|---|---|
| `PRODUCT_RECEIVED` | `available += quantity`; v2: `supplier_id` в историю |
| `PRODUCT_SHIPPED` | `available -= quantity` |
| `PRODUCT_MOVED` | `available -= quantity` в `from_zone_id`, `+= quantity` в `to_zone_id` (две строки, один batch) |
| `PRODUCT_RESERVED` | `available -= quantity`, `reserved += quantity` |
| `PRODUCT_RELEASED` | `reserved -= quantity`, `available += quantity` |
| `INVENTORY_COUNTED` | `available = counted_quantity` (резерв не меняется) |
| `ORDER_CREATED` | заказ `CREATED`; по каждой позиции как `PRODUCT_RESERVED` |
| `ORDER_COMPLETED` | заказ `COMPLETED`; по каждой позиции `reserved -= quantity`, `available` не меняется |

Каждое событие также увеличивает `version` строк остатка и меняет итоги товара и зоны. Нарушения правил не применяются и уходят в DLQ (п. 7): нехватка остатка или резерва, повторное создание заказа, завершение несуществующего или уже завершённого заказа, превышение вместимости зоны (`zones`: ZONE-A/B/C — 1 000 000 шт., ZONE-SMALL — 100 шт.; зона не из справочника — без ограничения; проверяется, только когда занятость `available + reserved` растёт).

### П. 4. Идемпотентность (1 балл)

Две линии защиты:

1. **`processed_events`:** перед обработкой — чтение по `event_id` (QUORUM). Есть запись — событие не применяется (`outcome = DUPLICATE`), offset коммитится. Отметка пишется **в том же logged batch**, что и изменения: отметка без изменений (или наоборот) невозможна.
2. **`last_event_id` в строках остатка:** если batch уже в batchlog, но ещё не виден полностью, строка с `last_event_id` этого события тоже означает «уже применено».

Батч содержит абсолютные значения и помечен идемпотентным (драйвер может безопасно повторить его при таймауте); метки времени записи ставит клиент, поэтому повтор того же batch даёт то же состояние. Проверка — сценарий 2 (`test_04_idempotency.py`), включая повтор того же сообщения байт в байт.

### П. 5. Консистентность денормализованных таблиц (1 балл)

Все изменения одного события — строки трёх таблиц остатков (у перемещения и заказа — несколько строк), static-итоги товара и зоны, заказ, строки истории и отметка в `processed_events` — один **`BATCH LOGGED`** с CL QUORUM. Logged batch сначала записывается в batchlog на других нодах и затем применяется целиком, даже если координатор упал: ситуация «`inventory_by_zone` обновилась, а `inventory_by_product` — нет» невозможна. Временная ошибка — повтор того же batch (до 5 попыток), затем повтор обработки сообщения целиком. Ошибка, которую Cassandra не исправит повтором (например, `InvalidRequest`), — событие в DLQ с кодом `CASSANDRA_WRITE_REJECTED`.

Проверка — сценарий 3 и тест со случайной последовательностью операций по 3 товарам и 3 зонам: после неё строки трёх таблиц совпадают, итоги равны суммам строк (`test_05_consistency.py`).

### П. 6. События вне порядка (1 балл)

Подход — **timestamp с проверкой** по строке остатка. Событие применяется, только если его время не раньше `last_event_ts` каждой затронутой строки (у `ORDER_COMPLETED` — ещё и строки заказа). Иначе оно **игнорируется целиком** (`outcome = IGNORED_STALE`): частичное применение нарушило бы согласованность (перемещение уменьшило бы одну зону и не увеличило другую). Игнорирование записывается в историю (с нулевыми изменениями) и в `processed_events`, offset коммитится. События с равным временем применяются. Событие с временем больше чем на 24 ч в будущем отклоняется в DLQ: иначе оно сделало бы устаревшими все следующие события строки.

```
PRODUCT_RECEIVED 100, 12:00 → available 100
PRODUCT_SHIPPED   20, 12:05 → available 80
PRODUCT_RECEIVED  50, 12:02 → IGNORED_STALE, available 80
```

**Порядок между партициями.** Kafka гарантирует порядок только внутри партиции, а одну строку остатка меняют события из разных партиций: два заказа на один товар почти всегда лежат в разных партициях (ключ — `order_id`). Пока consumer успевает за потоком, это незаметно. Но когда накопился хвост (consumer был остановлен или Cassandra была недоступна), librdkafka отдаёт сообщения партиций в произвольном чередовании, и правило выше отбросило бы корректный `ORDER_CREATED`, прочитанный позже более нового заказа на тот же товар. Поэтому consumer (`merger.py`) держит буфер на каждую партицию и берёт из голов буферов сообщение с наименьшим временем записи в Kafka (CreateTime — порядок отправки из WMS), как Kafka Streams. Внутри партиции порядок по offset не меняется никогда. Если буфер партиции пуст, а в ней есть непрочитанные сообщения (известный high watermark больше следующего offset), слияние ждёт её до 1 с (`MERGE_MAX_IDLE_MS`) и затем продолжает без неё. Выбор — O(число партиций) на сообщение; буфер ограничен 1000 сообщений на партицию (дальше партиция ставится на паузу).

Проверка — сценарий 4 (`test_06_out_of_order.py`) и регрессионные проверки: после рестарта consumer с хвостом в трёх партициях и после восстановления кворума ни одно событие генератора не признано устаревшим и не ушло в DLQ.

### П. 7. Dead Letter Queue (1 балл)

Топик `warehouse-events-dlq` (1 партиция, retention 30 дней), ключ — исходный ключ, значение — JSON. Offset исходного сообщения коммитится только после подтверждения записи в DLQ; недоступность DLQ — временная ошибка (повтор), а не потеря события. Реальная запись (сценарий 5):

```json
{
  "original_event": {
    "event_type": "PRODUCT_SHIPPED", "schema_subject": "warehouse-events-warehouse.events.ProductShipped",
    "schema_version": 1, "schema_id": 9,
    "event_id": "1327ad01-9f82-4827-8c06-11f2bf1c4caf", "timestamp": "2026-12-10T16:31:50.209Z",
    "product_id": "IT-SKU-005-67b5627068", "zone_id": "IT-ZONE-A-44219594e1", "quantity": -5, "order_id": null
  },
  "original_message": {
    "key": "IT-SKU-005-67b5627068",
    "value_base64": "AAAAAAlIMTMyN2FkMDEtOWY4Mi00ODI3LThjMDYtMTFmMmJmMWM0Y2FmguffjMxoKklULVNLVS0wMDUtNjdiNTYyNzA2OChJVC1aT05FLUEtNDQyMTk1OTRlMQkA",
    "headers": {"event_type": "PRODUCT_SHIPPED", "event_id": "1327ad01-9f82-4827-8c06-11f2bf1c4caf"}
  },
  "error_reason": "Invalid quantity: -5 (must be positive)",
  "error_code": "VALIDATION_ERROR",
  "error_details": {"field": "quantity", "value": -5},
  "failed_at": "2026-12-10T16:31:50.212Z",
  "consumer_group": "warehouse-state-consumer",
  "kafka_metadata": {"topic": "warehouse-events", "partition": 2, "offset": 95, "timestamp": 1796920310209}
}
```

`original_event` — разобранное событие (если разобрать не удалось — `null`), `original_message` — исходные байты, по ним событие можно переотправить. Для непредвиденных исключений добавляется `stacktrace`. Заголовки сообщения DLQ: `error_code`, `source_topic`.

| Код | Когда |
|---|---|
| `DESERIALIZATION_ERROR` | не Avro / нет magic byte / неизвестный id схемы / лишние байты |
| `UNKNOWN_SCHEMA`, `UNKNOWN_EVENT_TYPE` | схема не из subject этого топика / неизвестный тип записи |
| `VALIDATION_ERROR` | `quantity ≤ 0`, `counted_quantity < 0`, пустые или слишком длинные id, перемещение в ту же зону, заказ без позиций, время > 24 ч в будущем |
| `INSUFFICIENT_STOCK`, `INSUFFICIENT_RESERVED` | не хватает доступного остатка / резерва |
| `ORDER_NOT_FOUND`, `ORDER_ALREADY_EXISTS`, `ORDER_STATE_CONFLICT` | состояние заказа не допускает операцию |
| `CAPACITY_EXCEEDED` | превышена вместимость зоны |
| `CASSANDRA_WRITE_REJECTED`, `PROCESSING_ERROR` | Cassandra отвергла запрос / непредвиденное исключение (со stacktrace) |

Просмотр: `make dlq`. Проверка — сценарий 5 и по случаю на каждый код (`test_07_dlq.py`).

### П. 8. Кластер Cassandra (1 балл)

- Три ноды `cassandra-1`, `cassandra-2`, `cassandra-3`, один датацентр `dc1` (`GossipingPropertyFileSnitch`), 16 токенов на ноду. Keyspace: `NetworkTopologyStrategy {'dc1': 3}` — каждая строка на всех трёх нодах.
- Все три ноды — seed, поэтому любая может перезапуститься, пока работают остальные. **Первый** запуск идёт по очереди (healthcheck предыдущей ноды): при параллельном старте seed-ноды могли не увидеть токены друг друга, и кластер распадался на несогласованные представления. У нод постоянные IP (`172.28.60.11–13`): иначе остановленная нода могла вернуться с адресом другой, и Cassandra отказывалась её запускать («A node with address … already exists»).
- Драйвер: `TokenAwarePolicy(DCAwareRoundRobinPolicy("dc1"))`, протокол v5, переподключение 1 … 10 с.

**Уровни согласованности: запись QUORUM, чтение QUORUM.** Обработка — read-modify-write: consumer читает строку, считает новое значение и записывает его. Если чтение не видит предыдущую запись, новое значение посчитается от старого, и изменение потеряется. Чтение видит последнюю подтверждённую запись, когда множества реплик пересекаются: R + W > RF; 2 + 2 > 3. При этом QUORUM (2 из 3) переживает потерю любой одной ноды — в отличие от ALL. Варианты, от которых отказался: запись ONE + чтение ALL — тоже R + W > RF, но чтение недоступно при падении любой ноды; запись ALL — то же для записи; ONE / ONE — быстрее, но остаток может «откатиться» при чтении с отставшей реплики. Уровни — переменные `CASSANDRA_WRITE_CONSISTENCY` и `CASSANDRA_READ_CONSISTENCY`; текущие видны в `/health` и в метрике `cassandra_consistency_level_info`.

Поведение при отказах (`make test-cluster`):

| Состояние | Обработка событий | `/health` |
|---|---|---|
| 3 ноды | всё работает | 200 |
| `docker stop cassandra-2` | всё работает (QUORUM = 2 из 3); пропущенные записи cassandra-2 получит через hinted handoff | 200 |
| ещё и `docker stop cassandra-3` | событие не применяется и не теряется: offset не коммитится, обработка повторяется с паузой, в DLQ ничего не уходит | 503 |
| `docker start cassandra-3` | ожидавшее событие применено (за секунды), хвост обработан по порядку | 200 |
| `docker start cassandra-2` | нода снова UN; чтение с CL=ONE только с неё возвращает актуальное значение | 200 |

`make cl-demo` (запросы через cqlsh на cassandra-1; чтение и запись строки `zones`):

```
== Все ноды работают (RF=3: ONE=1, QUORUM=2, ALL=3 реплики)
  ONE / QUORUM / ALL   read, write   OK

== Остановлена cassandra-2: живы 2 реплики из 3
  ONE     read   OK
  ONE     write  OK
  QUORUM  read   OK
  QUORUM  write  OK
  ALL     read   Unavailable: Cannot achieve consistency level ALL (нужно реплик: 3, живых: 2)
  ALL     write  Unavailable: Cannot achieve consistency level ALL (нужно реплик: 3, живых: 2)

== Остановлены cassandra-2 и cassandra-3: жива 1 реплика из 3
  ONE     read   OK
  ONE     write  OK
  QUORUM  read   Unavailable: Cannot achieve consistency level QUORUM (нужно реплик: 2, живых: 1)
  QUORUM  write  Unavailable: Cannot achieve consistency level QUORUM (нужно реплик: 2, живых: 1)
  ALL     read   Unavailable: Cannot achieve consistency level ALL (нужно реплик: 3, живых: 1)
  ALL     write  Unavailable: Cannot achieve consistency level ALL (нужно реплик: 3, живых: 1)
```

### П. 9. Мониторинг (1 балл)

**Метрики** (`GET :8080/metrics`):

| Метрика | Тип | Смысл |
|---|---|---|
| `consumer_lag{group,topic,partition}` | gauge | конец партиции − закоммиченный offset группы; по партициям |
| `events_processed_total{event_type,outcome}` | counter | обработанные события; outcome: `APPLIED`, `DUPLICATE`, `IGNORED_STALE`, `DLQ` |
| `event_processing_duration_seconds{event_type}` | histogram | от получения сообщения до commit offset |
| `cassandra_write_errors_total{error_type}` | counter | неудачные попытки записи batch (по типу исключения драйвера) |
| `dlq_messages_total{error_code}` | counter | события в DLQ |
| `event_processing_retries_total{source}` | counter | повторы после временных ошибок (`cassandra`, `schema_registry`, `dlq`) |
| `cassandra_read_errors_total`, `offset_commit_errors_total`, `consumer_assigned_partitions`, `consumer_healthy`, `consumer_dependency_up{dependency}` | — | служебные |

Лаг считается раз в 5 с через AdminClient (закоммиченные offset группы и конец партиций). Его отдаёт и consumer, и отдельный процесс `consumer-lag-exporter`: когда consumer остановлен, лаг продолжает расти на дашборде и запускает алерт.

**Health** (`GET :8080/health`): `200` и `"status": "UP"`, если consumer в группе и получил партиции, Kafka отвечает (лаг получен не позже 15 с назад), цикл обработки жив и Cassandra отвечает на чтение с QUORUM; иначе `503`. В теле — результат каждой проверки, назначенные партиции, лаг, живые ноды Cassandra и уровни согласованности.

```json
{"status": "UP", "checks": {"kafka": true, "consumer_group": true, "consumer_loop": true, "cassandra": true},
 "group": "warehouse-state-consumer", "topic": "warehouse-events", "assigned_partitions": [0, 1, 2],
 "consumer_lag": {"0": 0, "1": 0, "2": 0},
 "cassandra_live_hosts": ["172.28.60.11:9042", "172.28.60.12:9042", "172.28.60.13:9042"],
 "consistency": {"read": "QUORUM", "write": "QUORUM"}}
```

**Алерты** (`prometheus/alerts.yml`, вычисление раз в 5 с):

| Алерт | Условие | Уровень |
|---|---|---|
| `ConsumerLagHigh` | суммарный лаг > 50 сообщений дольше 15 с | warning |
| `ConsumerDown` | `/metrics` consumer недоступен дольше 15 с | critical |
| `ConsumerUnhealthy` | `/health` = 503 дольше 30 с | critical |
| `CassandraWriteErrors` | были ошибки записи за минуту | warning |
| `EventsInDeadLetterQueue` | были события в DLQ за 5 минут | info |

**Дашборд Grafana** «Smart Warehouse — consumer» (обновление 5 с): показатели (health, суммарный лаг, throughput, p95, DLQ за час, число алертов warning / critical), лаг по партициям с порогом алерта, throughput по типам событий, ошибки записи в Cassandra, время обработки p50 / p95 / p99, исходы обработки, DLQ по кодам, таблица алертов, повторы, конец партиций и закоммиченные offset. JSON генерируется `grafana/generate_dashboard.py`.

Измерено на этом стенде (Docker Desktop, macOS; 1-минутное окно при ~5 событиях/с): время обработки события p50 ≈ 8 300 мкс, p95 ≈ 22 800 мкс, p99 ≈ 34 400 мкс — в основном два последовательных обращения к Cassandra с QUORUM (чтения и batch).

### П. 10. Эволюция схем (1 балл)

**Стратегия.** Один топик для всех типов событий, у каждого типа своя схема Avro (запись `warehouse.events.<Type>`) и свой subject: `TopicRecordNameStrategy`, `warehouse-events-warehouse.events.<Type>`. Совместимость каждого subject — **BACKWARD**: новая схема должна читать данные, записанные предыдущей; Schema Registry отклоняет несовместимую версию при регистрации.

Сообщение несёт id схемы, которой оно записано (Confluent wire format). Consumer берёт эту **writer schema** из Schema Registry по id и читает данные своей **reader schema** — последней версией из `schemas/`. Avro сам сопоставляет поля: событие v1 читается схемой v2 с `supplier_id = null` (default). Версия writer schema (1 или 2) сохраняется в историю (`schema_version`).

**ProductReceived v1 → v2:** добавлено поле `{"name": "supplier_id", "type": ["null", "string"], "default": null}` — BACKWARD-совместимо, потому что у нового поля есть default. Consumer обрабатывает обе версии (`events.py`, разбор по версии) и пишет `supplier_id` в новую колонку истории (`V006__supplier_id.cql`: `ALTER TABLE … ADD IF NOT EXISTS supplier_id text`). WMS по умолчанию пишет последней версией; `"schema_version": 1` — запись схемой v1 (поле `supplier_id` в таком запросе отклоняется с 422).

```bash
curl -s localhost:8081/subjects/warehouse-events-warehouse.events.ProductReceived/versions        # [1,2]
curl -s localhost:8081/config/warehouse-events-warehouse.events.ProductReceived                  # BACKWARD
```

**Как добавить новую версию схемы** (на примере ProductReceived v3 с полем `batch_number`):

1. Создать `schemas/product_received.v3.avsc`: копия v2 плюс новое поле **с default**, например `{"name": "batch_number", "type": ["null", "string"], "default": null}`. Удалять можно только поля с default; менять тип — только на совместимый по правилам Avro (например, `int` → `long`).
2. Проверить совместимость с последней зарегистрированной версией (нужен `jq`):
   ```bash
   jq -n --rawfile s schemas/product_received.v3.avsc '{schema: $s}' | curl -s -X POST \
     -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data @- \
     localhost:8081/compatibility/subjects/warehouse-events-warehouse.events.ProductReceived/versions/latest
   # {"is_compatible":true}
   ```
3. **Сначала consumer** (BACKWARD означает: новый читатель читает старые данные, поэтому читателей обновляют первыми): разбор версии 3 в `consumer-service/app/events.py` (`PARSERS`), если поле нужно хранить — миграция `V007__….cql` с `ALTER TABLE … ADD IF NOT EXISTS` и запись поля в `repository.py`. Пересобрать и перезапустить `cassandra-migrations` и `warehouse-consumer`. Consumer, который ещё не знает v3, тоже не сломается: неизвестная более новая версия читается его последней схемой, новое поле отбрасывается.
4. Зарегистрировать схему: `docker compose run --rm warehouse-init` — регистрирует недостающие версии по порядку, проверив совместимость, и сверяет номер версии в реестре с номером файла.
5. **Затем producer:** поле в модели `wms-service/app/models.py`, пересобрать и перезапустить `wms-service`.
6. Проверить: событие v2 и событие v3 обрабатываются, в истории разные `schema_version`; тест по образцу `tests/test_10_schema_evolution.py`.

Проверка — сценарий 8 (`test_10_schema_evolution.py`): в реестре версии `[1, 2]` и BACKWARD; поле без default отклоняется, с default — принимается; события v1 и v2 обработаны, `supplier_id` = `null` и `SUP-001`.

---

## 4. E2E-сценарии вручную

Автоматически их проверяют тесты (`make test`, `make test-cluster`, `make test-lag`); ниже — те же шаги руками, на чистой системе (`make reset && make up`: иначе, например, повторный `ORDER_CREATED` для `ORD-001` уйдёт в DLQ как `ORDER_ALREADY_EXISTS`). Вспомогательные функции:

```bash
ev() { curl -s -X POST localhost:8000/api/v1/events -H 'Content-Type: application/json' -d "$1"; echo; }
q()  { docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; $1"; }
```

**Сценарий 1 — базовый цикл** (`test_03_processing.py`):

```bash
ev '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'          # available 100
ev '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'           # 70 / reserved 30
ev '{"event_type":"PRODUCT_MOVED","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'  # A 50, B 20
ev '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'            # A 40
ev '{"event_type":"ORDER_CREATED","order_id":"ORD-001","items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'  # A 25 / 45
ev '{"event_type":"ORDER_COMPLETED","order_id":"ORD-001"}'                                               # A 25 / 30
q "SELECT zone_id, available_quantity, reserved_quantity, total_available FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"
q "SELECT status, items FROM warehouse.orders WHERE order_id='ORD-001';"
q "SELECT event_type, zone_id, available_delta, reserved_delta FROM warehouse.event_history_by_product WHERE product_id='SKU-001';"
```

**Сценарий 2 — идемпотентность** (`test_04_idempotency.py`): дважды одно событие с тем же `event_id` — `available` = 50, а не 100; во втором логе `"outcome": "DUPLICATE"`.

```bash
E='{"event_id":"0b6f0c5e-6a3c-4c4e-9d55-3f0d5f4f7a01","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
ev "$E"; ev "$E"
q "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A';"
```

**Сценарий 3 — консистентность** (`test_05_consistency.py`): после `PRODUCT_RECEIVED` SKU-003 / ZONE-A / 100 все три таблицы показывают 100.

**Сценарий 4 — вне порядка** (`test_06_out_of_order.py`):

```bash
ev '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"timestamp":"2026-12-10T12:00:00Z"}'
ev '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"timestamp":"2026-12-10T12:05:00Z"}'
ev '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"timestamp":"2026-12-10T12:02:00Z"}'
q "SELECT available_quantity, last_event_ts FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A';"  # 80
q "SELECT event_type, outcome, event_ts FROM warehouse.event_history_by_product WHERE product_id='SKU-004';"                           # IGNORED_STALE
```

**Сценарий 5 — DLQ** (`test_07_dlq.py`):

```bash
ev '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":-5}'
make dlq                                   # запись с error_code VALIDATION_ERROR (формат — п. 7)
curl -s -o /dev/null -w '%{http_code}\n' localhost:8080/health    # 200: consumer продолжает работу
```

**Сценарий 6 — отказ ноды** (`make test-cluster`, `make cl-demo`):

```bash
ev '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":200}'
docker stop cassandra-2
ev '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}'
q "SELECT available_quantity FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-006' AND zone_id='ZONE-A';"   # 150
docker exec cassandra-1 cqlsh -e "CONSISTENCY ALL; SELECT * FROM warehouse.zones;"   # Unavailable: 3 required, 2 alive
docker start cassandra-2 && make nodetool                                             # через 10–20 с три ноды UN
```

**Сценарий 7 — мониторинг** (`test_09_monitoring.py`, `make test-lag`): `/health` → 200; после событий растут `events_processed_total`; `docker compose stop warehouse-consumer` — на дашборде растёт лаг (генератор пишет 5 событий/с), через ~25 с алерт `ConsumerLagHigh` в состоянии firing (http://localhost:9090/alerts); `docker compose start warehouse-consumer` — лаг падает до 0, обработка продолжается с закоммиченного offset.

**Сценарий 8 — эволюция схем** (`test_10_schema_evolution.py`):

```bash
ev '{"event_type":"PRODUCT_RECEIVED","schema_version":1,"product_id":"SKU-008","zone_id":"ZONE-A","quantity":10}'
ev '{"event_type":"PRODUCT_RECEIVED","schema_version":2,"product_id":"SKU-008","zone_id":"ZONE-A","quantity":5,"supplier_id":"SUP-001"}'
q "SELECT event_type, schema_version, supplier_id, available_after FROM warehouse.event_history_by_product WHERE product_id='SKU-008';"
```

---

## 5. Ограничения и допущения

- **Один экземпляр consumer.** Обработка — read-modify-write без лёгких транзакций (LWT): два consumer, одновременно меняющие одну строку остатка, потеряли бы изменение. Группа и commit offset позволяют добавить экземпляры, но для этого нужны LWT (`IF version = ?`) или маршрутизация всех событий строки в одну партицию, что невозможно для многотоварных заказов. Один consumer — осознанное допущение.
- **Порядок между партициями** восстанавливается по CreateTime (п. 6) — так же точно, как синхронизированы часы отправителей; здесь отправитель один (WMS). Внутри партиции порядок точный.
- **Kafka — один брокер, RF=1** (фокус задания — Cassandra; отказоустойчивость Kafka разобрана в ДЗ 5).
- **История товара в одной партиции** растёт без ограничения; в продакшене ключ дополняется бакетом по времени: `PRIMARY KEY ((product_id, month), event_ts, …)`.
- **Повтор события, уже ушедшего в DLQ** (сбой между записью в DLQ и commit) положит его в DLQ ещё раз: исход DLQ не пишется в `processed_events`, поэтому дубликаты в DLQ возможны, потерь — нет.
- **Отметки `processed_events` живут 14 дней** — вдвое дольше retention топика (7 дней); более старое событие с тем же `event_id`, отправленное заново, будет обработано как новое.
- **Генератор** помнит своё состояние в памяти WMS; после перезапуска WMS он начинает с новыми заказами, старые остатки `GEN-*` остаются в Cassandra.
- Тест со случайной последовательностью операций (п. 5) иногда освобождает больше, чем зарезервировано; такие события ожидаемо попадают в DLQ (`INSUFFICIENT_RESERVED`).

## 6. Внешние зависимости

| Где | Пакеты |
|---|---|
| WMS Service | `fastapi==0.115.12`, `uvicorn==0.34.2`, `pydantic==2.11.4`, `confluent-kafka==2.10.0`, `fastavro==1.10.0`, `httpx==0.28.1` |
| Consumer Service | `confluent-kafka==2.10.0`, `fastavro==1.10.0`, `cassandra-driver==3.30.1`, `prometheus-client==0.26.0` |
| Тесты | `pytest==8.3.5`, `requests==2.32.3`, `confluent-kafka`, `fastavro`, `cassandra-driver`, `prometheus-client` (те же версии) |
| Образы | `apache/kafka:3.9.1`, `confluentinc/cp-schema-registry:7.9.1`, `cassandra:5.0.9`, `prom/prometheus:v3.16.0`, `grafana/grafana:11.6.0`, `python:3.12-slim` |
