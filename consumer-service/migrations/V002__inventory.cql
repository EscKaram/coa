-- Остатки. Три таблицы с одними и теми же данными под три запроса; consumer обновляет все три одним
-- logged batch (пункт 5). Количества — bigint, штуки.

-- Запрос: остаток товара в конкретной зоне.
--   SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
-- Составной partition key (product_id, zone_id): точечное чтение одной маленькой партиции. Это основная
-- строка остатка: consumer читает её перед обработкой события, а last_event_ts / last_event_id в ней —
-- версия строки для отбрасывания устаревших событий (пункт 6).
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id         text,
    zone_id            text,
    available_quantity bigint,
    reserved_quantity  bigint,
    version            bigint,
    last_event_id      uuid,
    last_event_type    text,
    last_event_ts      timestamp,
    PRIMARY KEY ((product_id, zone_id))
) WITH comment = 'Остаток товара в зоне; источник версии для проверки порядка событий';

-- Запрос: все остатки товара по всем зонам и итог по товару.
--   SELECT * FROM inventory_by_product WHERE product_id = ?;
-- Partition key product_id: все зоны товара в одной партиции, одно чтение. Clustering key zone_id —
-- строки отсортированы по зоне, одна строка на зону. Итог по всем зонам — static-колонки total_*:
-- они хранятся один раз на партицию и возвращаются с каждой строкой, отдельная таблица агрегатов не нужна.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id         text,
    zone_id            text,
    available_quantity bigint,
    reserved_quantity  bigint,
    last_event_ts      timestamp,
    total_available    bigint STATIC,
    total_reserved     bigint STATIC,
    PRIMARY KEY ((product_id), zone_id)
) WITH CLUSTERING ORDER BY (zone_id ASC)
  AND comment = 'Остатки товара по зонам + итог по товару (static)';

-- Запрос: все товары в зоне и заполненность зоны.
--   SELECT * FROM inventory_by_zone WHERE zone_id = ?;
-- Partition key zone_id, clustering key product_id. Static-колонки total_* — сколько товара лежит в зоне
-- (доступного и в резерве); по ним consumer проверяет вместимость зоны без чтения всей партиции.
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id            text,
    product_id         text,
    available_quantity bigint,
    reserved_quantity  bigint,
    last_event_ts      timestamp,
    total_available    bigint STATIC,
    total_reserved     bigint STATIC,
    PRIMARY KEY ((zone_id), product_id)
) WITH CLUSTERING ORDER BY (product_id ASC)
  AND comment = 'Товары в зоне + заполненность зоны (static)';
