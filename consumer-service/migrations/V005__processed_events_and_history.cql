-- Идемпотентность (пункт 4). Запрос: «обработано ли событие event_id?» — точечное чтение по partition key.
-- Строка пишется в том же logged batch, что и изменение остатков, поэтому отметка и изменение появляются
-- вместе. TTL 14 дней — вдвое больше хранения топика warehouse-events (7 дней): Kafka не может повторно
-- доставить событие старше своего retention, а отметки не копятся вечно.
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id        uuid PRIMARY KEY,
    event_type      text,
    outcome         text,
    event_ts        timestamp,
    kafka_partition int,
    kafka_offset    bigint,
    processed_at    timestamp
) WITH default_time_to_live = 1209600
  AND comment = 'Обработанные события (event_id) для отсева дубликатов';

-- История (аудит). Запрос: история товара, новые события первыми.
--   SELECT * FROM event_history_by_product WHERE product_id = ?;
-- Одна строка — изменение одной строки остатка (product, zone) одним событием: PRODUCT_MOVED даёт две строки,
-- ORDER_* — по строке на позицию. Clustering (event_ts DESC, event_id, zone_id): сортировка по времени
-- события, event_id и zone_id делают ключ уникальным. Проигнорированные устаревшие события тоже пишутся
-- (outcome = IGNORED_STALE, нулевые изменения) — видно, что событие пришло и почему не применено.
-- Ограничение: партиция растёт с историей товара; в продакшене ключ дополняется бакетом по времени
-- (например, месяцем): PRIMARY KEY ((product_id, month), ...).
CREATE TABLE IF NOT EXISTS warehouse.event_history_by_product (
    product_id          text,
    event_ts            timestamp,
    event_id            uuid,
    zone_id             text,
    event_type          text,
    outcome             text,
    available_delta     bigint,
    reserved_delta      bigint,
    available_after     bigint,
    reserved_after      bigint,
    counterpart_zone_id text,
    order_id            text,
    schema_version      int,
    kafka_partition     int,
    kafka_offset        bigint,
    processed_at        timestamp,
    PRIMARY KEY ((product_id), event_ts, event_id, zone_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC, zone_id ASC)
  AND comment = 'История изменений остатков товара';
