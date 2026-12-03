"""Модель запроса POST /api/v1/events: одно складское событие, тип задаётся полем event_type.

WMS проверяет только структуру события (обязательные поля, типы, соответствие схеме Avro выбранной версии).
Бизнес-правила — положительное количество, достаточный остаток, существование заказа — проверяет consumer:
только он знает текущее состояние склада. Нарушения уходят в DLQ (пункт 7), поэтому, например,
PRODUCT_SHIPPED с quantity=-5 принимается здесь и попадает в warehouse-events-dlq.
"""

import uuid
from datetime import datetime, timezone
from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator

from whcommon.catalog import ORDER_EVENT_TYPES


class _EventBase(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: uuid.UUID | None = Field(
        default=None, description="Если не задан, генерируется. Повтор с тем же event_id — дубликат (пункт 4)."
    )
    timestamp: datetime | None = Field(
        default=None,
        description="Время операции; если не задано — текущее. Без часового пояса трактуется как UTC.",
    )
    schema_version: int | None = Field(
        default=None, ge=1, description="Версия схемы Avro для сериализации; по умолчанию последняя."
    )

    @field_validator("timestamp")
    @classmethod
    def _utc(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)

    def partition_key(self) -> str:
        return self.order_id if self.event_type in ORDER_EVENT_TYPES else self.product_id

    def to_record(self, event_id: str, timestamp: datetime) -> dict[str, Any]:
        """Поля записи Avro: всё, кроме event_type (задаётся именем записи) и schema_version."""
        data = self.model_dump(exclude={"event_type", "schema_version", "event_id", "timestamp"})
        return {"event_id": event_id, "timestamp": timestamp, **data}


class ProductReceivedIn(_EventBase):
    event_type: Literal["PRODUCT_RECEIVED"]
    product_id: str
    zone_id: str
    quantity: int
    supplier_id: str | None = Field(default=None, description="Есть только в схеме v2")

    def to_record(self, event_id: str, timestamp: datetime) -> dict[str, Any]:
        record = super().to_record(event_id, timestamp)
        if record.get("supplier_id") is None:
            # Без поставщика поле не передаётся: так событие можно сериализовать и схемой v1.
            record.pop("supplier_id", None)
        return record


class ProductShippedIn(_EventBase):
    event_type: Literal["PRODUCT_SHIPPED"]
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None = None


class ProductMovedIn(_EventBase):
    event_type: Literal["PRODUCT_MOVED"]
    product_id: str
    from_zone_id: str
    to_zone_id: str
    quantity: int


class ProductReservedIn(_EventBase):
    event_type: Literal["PRODUCT_RESERVED"]
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None = None


class ProductReleasedIn(_EventBase):
    event_type: Literal["PRODUCT_RELEASED"]
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None = None


class InventoryCountedIn(_EventBase):
    event_type: Literal["INVENTORY_COUNTED"]
    product_id: str
    zone_id: str
    counted_quantity: int


class OrderItemIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: str
    zone_id: str
    quantity: int


class OrderCreatedIn(_EventBase):
    event_type: Literal["ORDER_CREATED"]
    order_id: str
    items: list[OrderItemIn]


class OrderCompletedIn(_EventBase):
    event_type: Literal["ORDER_COMPLETED"]
    order_id: str


WarehouseEventIn = Annotated[
    Union[
        ProductReceivedIn,
        ProductShippedIn,
        ProductMovedIn,
        ProductReservedIn,
        ProductReleasedIn,
        InventoryCountedIn,
        OrderCreatedIn,
        OrderCompletedIn,
    ],
    Field(discriminator="event_type"),
]


class PublishResponse(BaseModel):
    event_id: str
    event_type: str
    timestamp: datetime
    topic: str
    partition: int
    offset: int
    key: str
    schema_subject: str
    schema_version: int
    schema_id: int
