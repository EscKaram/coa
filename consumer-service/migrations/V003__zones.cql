-- Справочник зон: вместимость в штуках (доступное + зарезервированное). Запрос — по zone_id; таблица
-- маленькая, consumer держит её в памяти и перечитывает раз в 30 с. Зона, которой нет в справочнике,
-- считается зоной без ограничения вместимости.
CREATE TABLE IF NOT EXISTS warehouse.zones (
    zone_id     text PRIMARY KEY,
    capacity    bigint,
    description text
) WITH comment = 'Зоны склада и их вместимость';

INSERT INTO warehouse.zones (zone_id, capacity, description) VALUES ('ZONE-A', 1000000, 'Стеллажи, ряд A');
INSERT INTO warehouse.zones (zone_id, capacity, description) VALUES ('ZONE-B', 1000000, 'Стеллажи, ряд B');
INSERT INTO warehouse.zones (zone_id, capacity, description) VALUES ('ZONE-C', 1000000, 'Стеллажи, ряд C');
INSERT INTO warehouse.zones (zone_id, capacity, description) VALUES ('ZONE-SMALL', 100, 'Ячейка на 100 штук: пример CAPACITY_EXCEEDED');
