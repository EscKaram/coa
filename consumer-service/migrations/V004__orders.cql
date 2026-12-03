-- Заказы. Запрос: заказ по order_id (ORDER_COMPLETED читает позиции заказа, чтобы списать резерв).
-- Позиции хранятся в самой строке заказа (list<frozen<order_item>>): заказ читается и пишется целиком,
-- отдельная таблица позиций потребовала бы второго запроса.
CREATE TYPE IF NOT EXISTS warehouse.order_item (
    product_id text,
    zone_id    text,
    quantity   bigint
);

CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id      text PRIMARY KEY,
    status        text,
    items         list<frozen<order_item>>,
    created_at    timestamp,
    completed_at  timestamp,
    last_event_id uuid,
    last_event_ts timestamp
) WITH comment = 'Заказы на отгрузку: статус CREATED / COMPLETED и позиции';
