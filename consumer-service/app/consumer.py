"""Цикл обработки warehouse-events (пункт 1): at-least-once, commit после записи в Cassandra.

Сообщения разных партиций обрабатываются в порядке их записи в Kafka (merger.py: слияние по CreateTime),
внутри партиции — строго по offset. Для каждого сообщения, по одному:
  1. разбор Avro (decoder) и проверка полей (events.parse_event);
  2. проверка processed_events по event_id — дубликат пропускается (пункт 4);
  3. чтение текущего состояния затронутых строк с QUORUM;
  4. processor.apply: план записи, либо «устарело» (пункт 6), либо нарушение бизнес-правила;
  5. запись плана одним logged batch с QUORUM (пункт 5);
  6. синхронный commit offset этого сообщения.
Событие, которое нельзя обработать (шаги 1, 4, отказ Cassandra принять запрос), уходит в DLQ, и только
после подтверждения записи в DLQ его offset коммитится (пункт 7) — цикл не останавливается.

Временная недоступность (Cassandra, Schema Registry, Kafka для DLQ) — не повод терять событие или класть
его в DLQ: offset не коммитится, сообщение остаётся головой буфера своей партиции и через паузу
обрабатывается снова; более поздние сообщения других партиций его не обгоняют. Пауза растёт от
RETRY_BACKOFF_BASE_MS до RETRY_BACKOFF_MAX_MS; poll() при этом продолжает вызываться, consumer остаётся
в группе.

Сбой процесса между записью в Cassandra и commit приводит к повторной доставке после рестарта — её
отсекает processed_events. Так обработка становится «эффективно однократной» поверх at-least-once.
"""

import logging
import random
import threading
import time
import traceback
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from confluent_kafka import Consumer, KafkaError, KafkaException, Message, TopicPartition

from . import metrics, processor
from .config import Settings
from .decoder import DecodedEvent, Decoder
from .dlq import DlqPublisher
from .errors import EventRejected, TransientError
from .events import WarehouseEvent, parse_event
from .merger import PartitionMerger
from .repository import CassandraRepository

logger = logging.getLogger("consumer.loop")

# Сколько сообщений забирается из очереди librdkafka за один неблокирующий вызов consume().
FETCH_BATCH = 500


@dataclass(frozen=True)
class Result:
    outcome: str
    event_type: str
    event_id: str | None = None
    schema_version: int | None = None
    detail: str | None = None


class EventConsumer:
    def __init__(self, settings: Settings, repo: CassandraRepository, decoder: Decoder, dlq: DlqPublisher):
        self._settings = settings
        self._repo = repo
        self._decoder = decoder
        self._dlq = dlq
        self._max_future_skew = timedelta(seconds=settings.max_future_skew_s)
        self._stop = threading.Event()
        self._retries: dict[tuple[int, int], int] = {}
        self._merger = PartitionMerger(max_idle_s=settings.merge_max_idle_ms / 1000)
        self._paused: set[int] = set()
        self.assignment: set[int] = set()
        self.last_poll = time.monotonic()
        self.running = False
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.consumer_group,
                "client.id": "warehouse-state-consumer",
                # Offset коммитится вручную и только после обработки; авто-коммит и авто-сохранение выключены.
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                # Группа без закоммиченных offset (первый запуск) читает топик с начала.
                "auto.offset.reset": "earliest",
                "isolation.level": "read_committed",
                "session.timeout.ms": 15000,
                "max.poll.interval.ms": 300000,
                # Предвыборка librdkafka ограничена 16 МиБ; свой буфер слияния ограничен паузой партиции.
                "queued.max.messages.kbytes": 16384,
                "error_cb": self._on_error,
            }
        )

    # ---------- жизненный цикл ----------

    def stop(self) -> None:
        self._stop.set()

    def run(self) -> None:
        self._consumer.subscribe(
            [self._settings.topic], on_assign=self._on_assign, on_revoke=self._on_revoke, on_lost=self._on_revoke
        )
        self.running = True
        logger.info(
            "consumer started",
            extra={"topic": self._settings.topic, "group": self._settings.consumer_group, "dlq_topic": self._dlq.topic},
        )
        try:
            ready = False
            while not self._stop.is_set():
                # Есть что обрабатывать — только забрать уже полученное; иначе подождать до 200 мс.
                self._fetch(block=not ready)
                skipped_before = self._merger.waited_out()
                msg = self._merger.next(time.monotonic())
                ready = msg is not None
                if self._merger.waited_out() != skipped_before:
                    logger.warning(
                        "partitions did not deliver within merge idle time, continuing without them",
                        extra={"partitions": self._merger.waited_out(), "max_idle_ms": self._settings.merge_max_idle_ms},
                    )
                if msg is not None and self._handle(msg):
                    self._merger.pop(msg)
        finally:
            self.running = False
            # Offset уже закоммичены после каждого сообщения; close() только покидает группу.
            self._consumer.close()
            logger.info("consumer stopped")

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.assignment |= {p.partition for p in partitions}
        metrics.ASSIGNED_PARTITIONS.set(len(self.assignment))
        try:
            committed = {tp.partition: tp.offset for tp in consumer.committed(partitions, timeout=10)}
        except KafkaException as exc:
            logger.warning("committed offsets unavailable", extra={"error": str(exc)})
            committed = {}
        watermarks = {}
        for tp in partitions:
            try:
                low, high = consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition), timeout=5)
            except KafkaException:
                low, high = -1, -1
            watermarks[tp.partition] = [low, high]
            # Первое сообщение придёт с закоммиченного offset, а без коммитов — с начала партиции.
            start = committed.get(tp.partition, -1)
            self._merger.assign(tp.partition, start if start >= 0 else low, high)
        # Обработка продолжится с закоммиченного offset; -1001 — коммитов ещё не было (читается с начала).
        logger.info("partitions assigned", extra={"committed_offsets": committed, "watermarks": watermarks})

    def _on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self.assignment -= {p.partition for p in partitions}
        metrics.ASSIGNED_PARTITIONS.set(len(self.assignment))
        for tp in partitions:
            self._merger.revoke(tp.partition)
            self._paused.discard(tp.partition)
        self._retries = {k: v for k, v in self._retries.items() if k[0] in self.assignment}
        logger.info("partitions revoked", extra={"partitions": sorted(p.partition for p in partitions)})

    def _on_error(self, error: KafkaError) -> None:
        logger.warning("kafka client error", extra={"code": error.name(), "error": error.str()})

    def _on_message_error(self, error: KafkaError) -> None:
        if error.fatal():
            raise KafkaException(error)
        logger.warning("kafka consume error", extra={"code": error.name(), "error": error.str()})

    # ---------- получение сообщений ----------

    def _fetch(self, block: bool) -> None:
        first = self._consumer.poll(0.2 if block else 0)
        batch = [first] if first is not None else []
        batch += self._consumer.consume(num_messages=FETCH_BATCH, timeout=0)
        self.last_poll = time.monotonic()
        for msg in batch:
            if msg.error() is not None:
                self._on_message_error(msg.error())
            else:
                self._merger.add(msg)
        # High watermark пустых партиций: есть ли в них непрочитанное (локальные данные librdkafka, без запроса).
        for partition in self._merger.empty_partitions():
            try:
                _, high = self._consumer.get_watermark_offsets(
                    TopicPartition(self._settings.topic, partition), cached=True
                )
            except KafkaException:
                continue
            self._merger.update_high(partition, high)
        self._apply_backpressure()

    def _apply_backpressure(self) -> None:
        limit = self._settings.max_buffered_per_partition
        pause = [p for p in self._merger.partitions if p not in self._paused and self._merger.buffered(p) >= limit]
        resume = [p for p in self._paused if self._merger.buffered(p) <= limit // 2]
        if pause:
            self._consumer.pause([TopicPartition(self._settings.topic, p) for p in pause])
            self._paused.update(pause)
        if resume:
            self._consumer.resume([TopicPartition(self._settings.topic, p) for p in resume])
            self._paused.difference_update(resume)

    # ---------- одно сообщение ----------

    def _handle(self, msg: Message) -> bool:
        """True — сообщение обработано (состояние записано или событие в DLQ), offset закоммичен."""
        started = time.perf_counter()
        try:
            result = self._process(msg)
        except TransientError as exc:
            self._retry_later(msg, exc)
            return False
        self._commit(msg)
        self._retries.pop((msg.partition(), msg.offset()), None)

        duration = time.perf_counter() - started
        metrics.EVENT_DURATION.labels(event_type=result.event_type).observe(duration)
        metrics.EVENTS_PROCESSED.labels(event_type=result.event_type, outcome=result.outcome).inc()
        logger.log(
            logging.WARNING if result.outcome == "DLQ" else logging.INFO,
            "event processed",
            extra={
                "event_id": result.event_id,
                "event_type": result.event_type,
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "outcome": result.outcome,
                "schema_version": result.schema_version,
                "detail": result.detail,
                "duration_us": round(duration * 1_000_000),
            },
        )
        return True

    def _process(self, msg: Message) -> Result:
        decoded: DecodedEvent | None = None
        event: WarehouseEvent | None = None
        try:
            decoded = self._decoder.decode(msg.value())
            event = parse_event(decoded, datetime.now(timezone.utc), self._max_future_skew)
            outcome, detail = self._apply(event, msg)
            return Result(outcome, event.meta.event_type, str(event.meta.event_id), event.meta.schema_version, detail)
        except TransientError:
            raise
        except EventRejected as rejected:
            return self._to_dlq(msg, rejected, decoded, event)
        except Exception as exc:  # noqa: BLE001 — непредвиденная ошибка не должна останавливать цикл
            rejected = EventRejected(
                "PROCESSING_ERROR", f"{type(exc).__name__}: {exc}", stacktrace=traceback.format_exc()
            )
            logger.exception("unexpected error while processing event", extra={"offset": msg.offset()})
            return self._to_dlq(msg, rejected, decoded, event)

    def _apply(self, event: WarehouseEvent, msg: Message) -> tuple[str, str | None]:
        meta = event.meta
        previous = self._repo.is_processed(meta.event_id)
        if previous is not None:
            return processor.DUPLICATE, f"event_id already processed with outcome {previous}"

        order_id = processor.order_id_of(event)
        order = self._repo.load_order(order_id) if order_id is not None else None
        keys = processor.state_keys(event, order)
        snapshot = self._repo.load_snapshot(keys, order)
        plan = processor.apply(event, snapshot)
        if plan.outcome == processor.DUPLICATE:
            # Строки уже содержат это событие: batch записан в batchlog и будет применён целиком.
            return plan.outcome, plan.reason
        self._repo.write(plan, meta, msg.partition(), msg.offset())
        return plan.outcome, plan.reason

    def _to_dlq(
        self, msg: Message, rejected: EventRejected, decoded: DecodedEvent | None, event: WarehouseEvent | None
    ) -> Result:
        delivery = self._dlq.publish(msg, rejected, decoded)
        metrics.DLQ_MESSAGES.labels(error_code=rejected.code).inc()
        event_type = decoded.event_type if decoded is not None else "UNKNOWN"
        event_id = None
        if event is not None:
            event_id = str(event.meta.event_id)
        elif decoded is not None and decoded.data.get("event_id") is not None:
            event_id = str(decoded.data["event_id"])
        detail = f"{rejected.code}: {rejected.reason} (dlq partition {delivery['partition']} offset {delivery['offset']})"
        return Result("DLQ", event_type, event_id, decoded.schema_version if decoded else None, detail)

    def _commit(self, msg: Message) -> None:
        try:
            self._consumer.commit(message=msg, asynchronous=False)
        except KafkaException as exc:
            # Состояние уже записано. Если процесс упадёт до следующего успешного commit, сообщение придёт
            # снова и будет отсеяно как дубликат по processed_events.
            metrics.OFFSET_COMMIT_ERRORS.inc()
            logger.warning(
                "offset commit failed",
                extra={"partition": msg.partition(), "offset": msg.offset(), "error": str(exc)},
            )

    def _retry_later(self, msg: Message, exc: TransientError) -> None:
        key = (msg.partition(), msg.offset())
        attempt = self._retries.get(key, 0) + 1
        self._retries[key] = attempt
        s = self._settings
        backoff_ms = min(s.retry_backoff_max_ms, s.retry_backoff_base_ms * 2 ** min(attempt - 1, 10))
        backoff_ms *= random.uniform(0.8, 1.0)
        metrics.PROCESSING_RETRIES.labels(source=exc.source).inc()
        logger.warning(
            "event processing failed, offset not committed, will retry",
            extra={
                "topic": msg.topic(),
                "partition": msg.partition(),
                "offset": msg.offset(),
                "attempt": attempt,
                "retry_in_ms": round(backoff_ms),
                "source": exc.source,
                "error": exc.reason,
            },
        )
        # Сообщение остаётся головой буфера своей партиции: после паузы оно будет обработано снова.
        self._stop.wait(backoff_ms / 1000)
