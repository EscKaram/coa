-- Пункт 10: схема ProductReceived v2 добавила необязательное поле supplier_id. Колонка в истории:
-- для события v2 — значение из события, для v1 и для остальных типов событий — null (не записывается).
ALTER TABLE warehouse.event_history_by_product ADD IF NOT EXISTS supplier_id text;
