"""Доменные события consumer и их разбор из записей Avro с явной обработкой версий схем (пункт 10).

Разбор выбирается по паре (тип события, версия схемы записи в Schema Registry). Для PRODUCT_RECEIVED
их две:
- v1 — поля supplier_id в событии нет, у доменного события supplier_id = None;
- v2 — supplier_id берётся из события (null, если продюсер его не передал).
Событие версии, о которой consumer ещё не знает (новее его схем), разбирается функцией последней известной
версии: decoder уже привёл запись к схеме чтения consumer, лишние поля отброшены.

Здесь же — проверка бизнес-валидности полей (пункт 7): нарушения дают ValidationError и событие уходит в DLQ.
"""

import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable, Union

from .decoder import DecodedEvent
from .errors import ValidationError

MAX_ID_LENGTH = 128
MAX_ORDER_ITEMS = 100


@dataclass(frozen=True)
class EventMeta:
    event_id: uuid.UUID
    event_type: str
    timestamp: datetime
    schema_version: int


@dataclass(frozen=True)
class ProductReceived:
    meta: EventMeta
    product_id: str
    zone_id: str
    quantity: int
    supplier_id: str | None


@dataclass(frozen=True)
class ProductShipped:
    meta: EventMeta
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None


@dataclass(frozen=True)
class ProductMoved:
    meta: EventMeta
    product_id: str
    from_zone_id: str
    to_zone_id: str
    quantity: int


@dataclass(frozen=True)
class ProductReserved:
    meta: EventMeta
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None


@dataclass(frozen=True)
class ProductReleased:
    meta: EventMeta
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None


@dataclass(frozen=True)
class InventoryCounted:
    meta: EventMeta
    product_id: str
    zone_id: str
    counted_quantity: int


@dataclass(frozen=True)
class OrderItem:
    product_id: str
    zone_id: str
    quantity: int


@dataclass(frozen=True)
class OrderCreated:
    meta: EventMeta
    order_id: str
    items: tuple[OrderItem, ...]


@dataclass(frozen=True)
class OrderCompleted:
    meta: EventMeta
    order_id: str


WarehouseEvent = Union[
    ProductReceived,
    ProductShipped,
    ProductMoved,
    ProductReserved,
    ProductReleased,
    InventoryCounted,
    OrderCreated,
    OrderCompleted,
]


# ---------- проверки полей ----------


def _identifier(data: dict[str, Any], name: str, optional: bool = False) -> str | None:
    value = data.get(name)
    if value is None and optional:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"Invalid {name}: {value!r} (must be a non-empty string)", name, value)
    if value != value.strip() or len(value) > MAX_ID_LENGTH:
        raise ValidationError(
            f"Invalid {name}: {value!r} (no surrounding spaces, at most {MAX_ID_LENGTH} characters)", name, value
        )
    return value


def _positive(data: dict[str, Any], name: str = "quantity") -> int:
    value = data.get(name)
    if not isinstance(value, int) or value <= 0:
        raise ValidationError(f"Invalid {name}: {value} (must be positive)", name, value)
    return value


def _non_negative(data: dict[str, Any], name: str) -> int:
    value = data.get(name)
    if not isinstance(value, int) or value < 0:
        raise ValidationError(f"Invalid {name}: {value} (must be zero or positive)", name, value)
    return value


def _meta(decoded: DecodedEvent, now: datetime, max_future_skew: timedelta) -> EventMeta:
    raw_id = decoded.data.get("event_id")
    try:
        event_id = raw_id if isinstance(raw_id, uuid.UUID) else uuid.UUID(str(raw_id))
    except ValueError:
        raise ValidationError(f"Invalid event_id: {raw_id!r} (must be a UUID)", "event_id", str(raw_id)) from None
    timestamp = decoded.data.get("timestamp")
    if not isinstance(timestamp, datetime):
        raise ValidationError(f"Invalid timestamp: {timestamp!r}", "timestamp", str(timestamp))
    if timestamp > now + max_future_skew:
        raise ValidationError(
            f"Invalid timestamp: {timestamp.isoformat()} is more than {max_future_skew} ahead of consumer time",
            "timestamp",
            timestamp.isoformat(),
        )
    return EventMeta(event_id, decoded.event_type, timestamp, decoded.schema_version)


# ---------- разбор по (тип, версия) ----------


def _product_received_v1(d: dict[str, Any], meta: EventMeta) -> ProductReceived:
    # В схеме v1 нет supplier_id: поставщик неизвестен.
    return ProductReceived(meta, _identifier(d, "product_id"), _identifier(d, "zone_id"), _positive(d), None)


def _product_received_v2(d: dict[str, Any], meta: EventMeta) -> ProductReceived:
    # v2: supplier_id — необязательное поле, null по умолчанию.
    supplier_id = _identifier(d, "supplier_id", optional=True)
    return ProductReceived(meta, _identifier(d, "product_id"), _identifier(d, "zone_id"), _positive(d), supplier_id)


def _product_shipped_v1(d: dict[str, Any], meta: EventMeta) -> ProductShipped:
    return ProductShipped(
        meta, _identifier(d, "product_id"), _identifier(d, "zone_id"), _positive(d), _identifier(d, "order_id", True)
    )


def _product_moved_v1(d: dict[str, Any], meta: EventMeta) -> ProductMoved:
    source, target = _identifier(d, "from_zone_id"), _identifier(d, "to_zone_id")
    if source == target:
        raise ValidationError(f"Invalid move: from_zone_id and to_zone_id are both {source!r}", "to_zone_id", target)
    return ProductMoved(meta, _identifier(d, "product_id"), source, target, _positive(d))


def _product_reserved_v1(d: dict[str, Any], meta: EventMeta) -> ProductReserved:
    return ProductReserved(
        meta, _identifier(d, "product_id"), _identifier(d, "zone_id"), _positive(d), _identifier(d, "order_id", True)
    )


def _product_released_v1(d: dict[str, Any], meta: EventMeta) -> ProductReleased:
    return ProductReleased(
        meta, _identifier(d, "product_id"), _identifier(d, "zone_id"), _positive(d), _identifier(d, "order_id", True)
    )


def _inventory_counted_v1(d: dict[str, Any], meta: EventMeta) -> InventoryCounted:
    return InventoryCounted(
        meta, _identifier(d, "product_id"), _identifier(d, "zone_id"), _non_negative(d, "counted_quantity")
    )


def _order_created_v1(d: dict[str, Any], meta: EventMeta) -> OrderCreated:
    raw_items = d.get("items") or []
    if not raw_items or len(raw_items) > MAX_ORDER_ITEMS:
        raise ValidationError(
            f"Invalid items: order must have 1..{MAX_ORDER_ITEMS} items, got {len(raw_items)}", "items", len(raw_items)
        )
    items = []
    for index, raw in enumerate(raw_items):
        try:
            items.append(OrderItem(_identifier(raw, "product_id"), _identifier(raw, "zone_id"), _positive(raw)))
        except ValidationError as exc:
            exc.details["item_index"] = index
            raise
    return OrderCreated(meta, _identifier(d, "order_id"), tuple(items))


def _order_completed_v1(d: dict[str, Any], meta: EventMeta) -> OrderCompleted:
    return OrderCompleted(meta, _identifier(d, "order_id"))


Parser = Callable[[dict[str, Any], EventMeta], WarehouseEvent]

PARSERS: dict[str, dict[int, Parser]] = {
    "PRODUCT_RECEIVED": {1: _product_received_v1, 2: _product_received_v2},
    "PRODUCT_SHIPPED": {1: _product_shipped_v1},
    "PRODUCT_MOVED": {1: _product_moved_v1},
    "PRODUCT_RESERVED": {1: _product_reserved_v1},
    "PRODUCT_RELEASED": {1: _product_released_v1},
    "INVENTORY_COUNTED": {1: _inventory_counted_v1},
    "ORDER_CREATED": {1: _order_created_v1},
    "ORDER_COMPLETED": {1: _order_completed_v1},
}


def parse_event(decoded: DecodedEvent, now: datetime, max_future_skew: timedelta) -> WarehouseEvent:
    meta = _meta(decoded, now, max_future_skew)
    versions = PARSERS[decoded.event_type]
    parser = versions.get(decoded.schema_version) or versions[max(versions)]
    return parser(decoded.data, meta)


def partition_key_of(event: WarehouseEvent) -> str:
    return event.order_id if isinstance(event, (OrderCreated, OrderCompleted)) else event.product_id
