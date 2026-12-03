"""Consumer lag по данным Kafka (пункт 9): для каждой партиции конец партиции (high watermark) минус
offset, закоммиченный группой. Если группа ещё ничего не закоммитила, отсчёт идёт от начала партиции
(auto.offset.reset = earliest).

Лаг считается через AdminClient, а не внутри цикла consumer, поэтому его может отдавать и отдельный
процесс (lag_exporter.py) — он продолжает показывать рост лага, когда consumer остановлен.
"""

import logging
import time

from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
from confluent_kafka.admin import AdminClient, OffsetSpec
from prometheus_client import Counter, Gauge, disable_created_metrics

from .config import Settings

logger = logging.getLogger("consumer.lag")

disable_created_metrics()

CONSUMER_LAG = Gauge(
    "consumer_lag",
    "Messages between the partition end offset and the consumer group's committed offset",
    ["group", "topic", "partition"],
)
TOPIC_END_OFFSET = Gauge("kafka_topic_end_offset", "Partition end offset (high watermark)", ["topic", "partition"])
COMMITTED_OFFSET = Gauge(
    "consumer_committed_offset", "Committed offset of the consumer group", ["group", "topic", "partition"]
)
LAG_COLLECTION_ERRORS = Counter("consumer_lag_collection_errors", "Failed consumer lag collections")


class LagCollector:
    def __init__(self, settings: Settings):
        self._group = settings.consumer_group
        self._topic = settings.topic
        self._admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers, "client.id": "lag-collector"})
        self.last_success: float | None = None
        self.last_lag: dict[int, int] = {}

    def collect(self, timeout: float = 5.0) -> dict[int, int]:
        metadata = self._admin.list_topics(self._topic, timeout=timeout)
        topic = metadata.topics.get(self._topic)
        if topic is None or topic.error is not None or not topic.partitions:
            raise RuntimeError(f"topic {self._topic} metadata unavailable: {topic.error if topic else 'missing'}")
        partitions = [TopicPartition(self._topic, p) for p in sorted(topic.partitions)]

        group_request = [ConsumerGroupTopicPartitions(self._group, partitions)]
        committed_result = self._admin.list_consumer_group_offsets(group_request, request_timeout=timeout)
        committed = {tp.partition: tp.offset for tp in committed_result[self._group].result(timeout=timeout).topic_partitions}

        latest = self._admin.list_offsets({tp: OffsetSpec.latest() for tp in partitions}, request_timeout=timeout)
        end = {tp.partition: future.result(timeout=timeout).offset for tp, future in latest.items()}
        missing = [tp for tp in partitions if committed.get(tp.partition, -1) < 0]
        start = {}
        if missing:
            earliest = self._admin.list_offsets({tp: OffsetSpec.earliest() for tp in missing}, request_timeout=timeout)
            start = {tp.partition: future.result(timeout=timeout).offset for tp, future in earliest.items()}

        lag = {}
        for tp in partitions:
            p = tp.partition
            position = committed[p] if committed.get(p, -1) >= 0 else start[p]
            lag[p] = max(0, end[p] - position)
            labels = {"topic": self._topic, "partition": str(p)}
            CONSUMER_LAG.labels(group=self._group, **labels).set(lag[p])
            TOPIC_END_OFFSET.labels(**labels).set(end[p])
            if committed.get(p, -1) >= 0:
                COMMITTED_OFFSET.labels(group=self._group, **labels).set(committed[p])
        self.last_success = time.monotonic()
        self.last_lag = lag
        return lag

    def kafka_ok(self, max_age_s: float) -> bool:
        return self.last_success is not None and time.monotonic() - self.last_success <= max_age_s
