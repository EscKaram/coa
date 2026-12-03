"""Доступ к Cassandra: чтение состояния перед обработкой события и запись плана одним logged batch.

Уровни согласованности (пункт 8), RF = 3:
- запись QUORUM (2 из 3 реплик подтвердили);
- чтение QUORUM. Consumer делает read-modify-write: читает остаток, считает новое абсолютное значение и
  пишет его. Чтение должно видеть предыдущую запись, иначе изменение потеряется или дубликат пройдёт
  проверку processed_events. QUORUM + QUORUM: 2 + 2 > 3, множества реплик чтения и записи пересекаются.
  С ONE чтение может попасть на реплику, которая пропустила запись (была недоступна, hints ещё не
  доставлены), и вернуть старое значение.

Запись события — один BATCH типа LOGGED (пункт 5): все строки всех таблиц + отметка processed_events +
история. Координатор сначала сохраняет batch в batchlog на других нодах и только потом применяет его;
если координатор упадёт посреди применения, batchlog доиграет оставшиеся изменения. Поэтому не бывает,
чтобы inventory_by_zone обновилась, а inventory_by_product — нет.

Повтор записи: batch содержит абсолютные значения и не зависит от числа применений, поэтому при таймауте
тот же batch пишется повторно (до CASSANDRA_WRITE_ATTEMPTS раз). Отметки времени записи ставит драйвер
(монотонные, на стороне клиента), так что запоздавшее применение старой копии batch из batchlog
проигрывает более новым записям по правилу last-write-wins.
"""

import logging
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Callable

from cassandra import ConsistencyLevel, InvalidRequest, Unauthorized
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, Session
from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy, TokenAwarePolicy
from cassandra.query import UNSET_VALUE, BatchStatement, BatchType, PreparedStatement

from . import metrics
from .config import Settings
from .errors import EventRejected, TransientError
from .events import EventMeta, OrderItem
from .processor import InventoryRow, OrderState, Plan, Snapshot, StateKeys, Totals

logger = logging.getLogger("consumer.cassandra")

# Ошибки, которые повтором не исправить: запрос неверен или запрещён. Всё остальное от драйвера
# (Unavailable, таймауты, NoHostAvailable, обрыв соединения) считается временной недоступностью.
PERMANENT_ERRORS = (InvalidRequest, Unauthorized, TypeError, ValueError)


class OrderItemUDT:
    """Пользовательский тип warehouse.order_item."""

    def __init__(self, product_id: str, zone_id: str, quantity: int):
        self.product_id = product_id
        self.zone_id = zone_id
        self.quantity = quantity


def _unset_if_none(value: Any) -> Any:
    # null в INSERT/UPDATE создаёт tombstone; незаданное значение — нет.
    return UNSET_VALUE if value is None else value


def _utc(value: datetime | None) -> datetime | None:
    # Драйвер возвращает timestamp как naive datetime в UTC.
    return value.replace(tzinfo=timezone.utc) if value is not None and value.tzinfo is None else value


def build_cluster(settings: Settings, consistency: str) -> Cluster:
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=settings.cassandra_local_dc)),
        consistency_level=ConsistencyLevel.name_to_value[consistency],
        request_timeout=settings.cassandra_request_timeout_s,
    )
    return Cluster(
        contact_points=list(settings.cassandra_contact_points),
        port=settings.cassandra_port,
        execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        # Cassandra 5.0 поддерживает протокол v5; без явного значения драйвер пробует бета-версии и пишет предупреждения.
        protocol_version=5,
        # Нода, вернувшаяся после остановки, переподключается в течение 10 с, а не до 10 минут (умолчание).
        reconnection_policy=ExponentialReconnectionPolicy(base_delay=1.0, max_delay=10.0),
        connect_timeout=5,
        control_connection_timeout=5,
    )


class CassandraRepository:
    def __init__(self, settings: Settings):
        self._settings = settings
        self.read_cl = ConsistencyLevel.name_to_value[settings.cassandra_read_consistency]
        self.write_cl = ConsistencyLevel.name_to_value[settings.cassandra_write_consistency]
        self._cluster = build_cluster(settings, settings.cassandra_read_consistency)
        self._session: Session = self._cluster.connect(settings.cassandra_keyspace)
        self._cluster.register_user_type(settings.cassandra_keyspace, "order_item", OrderItemUDT)
        self._zones: dict[str, int] = {}
        self._zones_loaded_at = 0.0
        self._prepare()
        logger.info(
            "cassandra connected",
            extra={
                "hosts": sorted(str(h.endpoint) for h in self._cluster.metadata.all_hosts()),
                "keyspace": settings.cassandra_keyspace,
                "read_consistency": settings.cassandra_read_consistency,
                "write_consistency": settings.cassandra_write_consistency,
            },
        )

    @classmethod
    def connect_with_retry(cls, settings: Settings, attempts: int = 60, delay_s: float = 3.0) -> "CassandraRepository":
        for attempt in range(1, attempts + 1):
            try:
                return cls(settings)
            except Exception as exc:  # noqa: BLE001 — кластер может ещё подниматься
                if attempt == attempts:
                    raise
                logger.warning("cassandra connect failed, retrying", extra={"attempt": attempt, "error": str(exc)})
                time.sleep(delay_s)
        raise AssertionError("unreachable")

    def _prepare(self) -> None:
        p: Callable[[str], PreparedStatement] = self._session.prepare
        self._sel_processed = p("SELECT outcome FROM processed_events WHERE event_id = ?")
        self._sel_row = p(
            "SELECT available_quantity, reserved_quantity, version, last_event_id, last_event_type, last_event_ts "
            "FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?"
        )
        self._sel_product_totals = p(
            "SELECT total_available, total_reserved FROM inventory_by_product WHERE product_id = ? LIMIT 1"
        )
        self._sel_zone_totals = p("SELECT total_available, total_reserved FROM inventory_by_zone WHERE zone_id = ? LIMIT 1")
        self._sel_order = p(
            "SELECT status, items, created_at, completed_at, last_event_id, last_event_ts FROM orders WHERE order_id = ?"
        )
        self._sel_zones = p("SELECT zone_id, capacity FROM zones")
        self._probe = p("SELECT zone_id FROM zones WHERE zone_id = ?")

        self._upd_row = p(
            "UPDATE inventory_by_product_zone SET available_quantity = ?, reserved_quantity = ?, version = ?, "
            "last_event_id = ?, last_event_type = ?, last_event_ts = ? WHERE product_id = ? AND zone_id = ?"
        )
        self._upd_by_product = p(
            "UPDATE inventory_by_product SET available_quantity = ?, reserved_quantity = ?, last_event_ts = ? "
            "WHERE product_id = ? AND zone_id = ?"
        )
        self._upd_product_totals = p(
            "UPDATE inventory_by_product SET total_available = ?, total_reserved = ? WHERE product_id = ?"
        )
        self._upd_by_zone = p(
            "UPDATE inventory_by_zone SET available_quantity = ?, reserved_quantity = ?, last_event_ts = ? "
            "WHERE zone_id = ? AND product_id = ?"
        )
        self._upd_zone_totals = p("UPDATE inventory_by_zone SET total_available = ?, total_reserved = ? WHERE zone_id = ?")
        self._ins_order = p(
            "INSERT INTO orders (order_id, status, items, created_at, completed_at, last_event_id, last_event_ts) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        self._ins_history = p(
            "INSERT INTO event_history_by_product (product_id, event_ts, event_id, zone_id, event_type, outcome, "
            "available_delta, reserved_delta, available_after, reserved_after, counterpart_zone_id, order_id, "
            "supplier_id, schema_version, kafka_partition, kafka_offset, processed_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        self._ins_processed = p(
            "INSERT INTO processed_events (event_id, event_type, outcome, event_ts, kafka_partition, kafka_offset, "
            "processed_at) VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        for statement in (self._upd_row, self._upd_by_product, self._upd_product_totals, self._upd_by_zone,
                          self._upd_zone_totals, self._ins_order, self._ins_history, self._ins_processed):
            statement.consistency_level = self.write_cl
            statement.is_idempotent = True
        for statement in (self._sel_processed, self._sel_row, self._sel_product_totals, self._sel_zone_totals,
                          self._sel_order, self._sel_zones):
            statement.consistency_level = self.read_cl
            statement.is_idempotent = True
        # Проверка готовности — с уровнем записи: если QUORUM недоступен, писать consumer всё равно не сможет.
        self._probe.consistency_level = self.write_cl

    # ---------- чтение ----------

    def _read(self, statements: list[tuple[PreparedStatement, tuple]]) -> list[list]:
        try:
            futures = [self._session.execute_async(s, params) for s, params in statements]
            return [list(f.result()) for f in futures]
        except PERMANENT_ERRORS:
            raise
        except Exception as exc:  # noqa: BLE001 — недоступность и таймауты драйвера
            metrics.CASSANDRA_READ_ERRORS.labels(error_type=type(exc).__name__).inc()
            raise TransientError(f"cassandra read failed: {type(exc).__name__}: {exc}", "cassandra") from exc

    def is_processed(self, event_id: uuid.UUID) -> str | None:
        rows = self._read([(self._sel_processed, (event_id,))])[0]
        return rows[0].outcome if rows else None

    def load_order(self, order_id: str) -> OrderState | None:
        rows = self._read([(self._sel_order, (order_id,))])[0]
        if not rows:
            return None
        r = rows[0]
        return OrderState(
            order_id=order_id,
            status=r.status,
            items=tuple(OrderItem(i.product_id, i.zone_id, int(i.quantity)) for i in (r.items or [])),
            created_at=_utc(r.created_at),
            completed_at=_utc(r.completed_at),
            last_event_id=r.last_event_id,
            last_event_ts=_utc(r.last_event_ts),
        )

    def zone_capacity(self) -> dict[str, int]:
        if time.monotonic() - self._zones_loaded_at > self._settings.zones_refresh_s:
            rows = self._read([(self._sel_zones, ())])[0]
            self._zones = {r.zone_id: int(r.capacity) for r in rows if r.capacity is not None}
            self._zones_loaded_at = time.monotonic()
        return self._zones

    def load_snapshot(self, keys: StateKeys, order: OrderState | None) -> Snapshot:
        statements = (
            [(self._sel_row, key) for key in keys.rows]
            + [(self._sel_product_totals, (p,)) for p in keys.products]
            + [(self._sel_zone_totals, (z,)) for z in keys.zones]
        )
        results = iter(self._read(statements))
        rows = {}
        for key in keys.rows:
            found = next(results)
            if found:
                r = found[0]
                rows[key] = InventoryRow(
                    product_id=key[0],
                    zone_id=key[1],
                    available=r.available_quantity or 0,
                    reserved=r.reserved_quantity or 0,
                    version=r.version or 0,
                    last_event_id=r.last_event_id,
                    last_event_type=r.last_event_type,
                    last_event_ts=_utc(r.last_event_ts),
                )
        product_totals = {p: self._totals(next(results)) for p in keys.products}
        zone_totals = {z: self._totals(next(results)) for z in keys.zones}
        return Snapshot(rows, product_totals, zone_totals, self.zone_capacity(), order)

    @staticmethod
    def _totals(found: list) -> Totals:
        if not found:
            return Totals()
        return Totals(found[0].total_available or 0, found[0].total_reserved or 0)

    # ---------- запись ----------

    def build_batch(self, plan: Plan, meta: EventMeta, partition: int, offset: int) -> BatchStatement:
        now = datetime.now(timezone.utc)
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=self.write_cl)
        for row in plan.rows:
            batch.add(
                self._upd_row,
                (row.available, row.reserved, row.version, row.last_event_id, row.last_event_type, row.last_event_ts,
                 row.product_id, row.zone_id),
            )
            batch.add(self._upd_by_product, (row.available, row.reserved, row.last_event_ts, row.product_id, row.zone_id))
            batch.add(self._upd_by_zone, (row.available, row.reserved, row.last_event_ts, row.zone_id, row.product_id))
        for product_id, totals in plan.product_totals.items():
            batch.add(self._upd_product_totals, (totals.available, totals.reserved, product_id))
        for zone_id, totals in plan.zone_totals.items():
            batch.add(self._upd_zone_totals, (totals.available, totals.reserved, zone_id))
        if plan.order is not None:
            o = plan.order
            batch.add(
                self._ins_order,
                (o.order_id, o.status, [OrderItemUDT(i.product_id, i.zone_id, i.quantity) for i in o.items],
                 o.created_at, _unset_if_none(o.completed_at), o.last_event_id, o.last_event_ts),
            )
        for h in plan.history:
            batch.add(
                self._ins_history,
                (h.product_id, meta.timestamp, meta.event_id, h.zone_id, meta.event_type, plan.outcome,
                 h.available_delta, h.reserved_delta, h.available_after, h.reserved_after,
                 _unset_if_none(h.counterpart_zone_id), _unset_if_none(h.order_id), _unset_if_none(h.supplier_id),
                 meta.schema_version, partition, offset, now),
            )
        batch.add(self._ins_processed, (meta.event_id, meta.event_type, plan.outcome, meta.timestamp, partition, offset, now))
        batch.is_idempotent = True
        return batch

    def write(self, plan: Plan, meta: EventMeta, partition: int, offset: int) -> None:
        """Пишет план одним logged batch; при временной ошибке повторяет тот же batch."""
        batch = self.build_batch(plan, meta, partition, offset)
        attempts = self._settings.write_attempts
        for attempt in range(1, attempts + 1):
            try:
                self._session.execute(batch)
                return
            except PERMANENT_ERRORS as exc:
                metrics.CASSANDRA_WRITE_ERRORS.labels(error_type=type(exc).__name__).inc()
                raise EventRejected(
                    "CASSANDRA_WRITE_REJECTED", f"cassandra rejected the batch: {type(exc).__name__}: {exc}"
                ) from exc
            except Exception as exc:  # noqa: BLE001 — недоступность и таймауты драйвера
                metrics.CASSANDRA_WRITE_ERRORS.labels(error_type=type(exc).__name__).inc()
                logger.warning(
                    "cassandra batch write failed",
                    extra={
                        "event_id": str(meta.event_id),
                        "attempt": attempt,
                        "max_attempts": attempts,
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                    },
                )
                if attempt == attempts:
                    raise TransientError(f"cassandra write failed: {type(exc).__name__}: {exc}", "cassandra") from exc
                time.sleep(min(2.0, 0.2 * 2 ** (attempt - 1)))
        raise AssertionError("unreachable")

    # ---------- служебное ----------

    def probe(self) -> None:
        """Готовность: чтение одной партиции с уровнем записи (QUORUM). Исключение — Cassandra недоступна."""
        self._session.execute(self._probe, ("__health__",), timeout=3)

    def live_hosts(self) -> list[str]:
        return sorted(str(h.endpoint) for h in self._cluster.metadata.all_hosts() if h.is_up)

    def close(self) -> None:
        self._cluster.shutdown()

