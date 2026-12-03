"""Общие помощники интеграционных тестов. Тесты работают в сети docker compose и обращаются к сервисам по
именам контейнеров; адреса приходят из окружения (сервис tests в docker-compose.yml).

Повторяемость: каждый тест работает со своими товарами, зонами и заказами (суффикс из uuid), поэтому тесты
можно запускать многократно на одной и той же базе, и они не трогают данные сценариев (SKU-001, ZONE-A…)
и генератора (GEN-*).
"""

import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pytest
import requests

WMS_URL = os.environ.get("WMS_URL", "http://wms-service:8000")
CONSUMER_URL = os.environ.get("CONSUMER_URL", "http://warehouse-consumer:8080")
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
CASSANDRA_CONTACT_POINTS = os.environ.get("CASSANDRA_CONTACT_POINTS", "cassandra-1").split(",")
PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090")
GRAFANA_URL = os.environ.get("GRAFANA_URL", "http://grafana:3000")
STATE_DIR = Path(os.environ.get("TEST_STATE_DIR", "/state"))

TOPIC = "warehouse-events"
DLQ_TOPIC = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
KEYSPACE = "warehouse"


def uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def iso(ts: datetime) -> str:
    return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def wait_until(check: Callable[[], Any], timeout: float = 30, interval: float = 0.5, what: str = "condition") -> Any:
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
        except Exception as exc:  # noqa: BLE001 — сервис может быть временно недоступен
            last = exc
        if last and not isinstance(last, Exception):
            return last
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout}s waiting for {what}; last value: {last!r}")


def save_state(name: str, data: dict) -> None:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    (STATE_DIR / f"{name}.json").write_text(json.dumps(data))


def load_state(name: str) -> dict:
    path = STATE_DIR / f"{name}.json"
    assert path.exists(), f"{path} not found: run the previous step of the make target first"
    return json.loads(path.read_text())


# ---------- WMS ----------


def post_event(event: dict[str, Any]) -> requests.Response:
    return requests.post(f"{WMS_URL}/api/v1/events", json=event, timeout=30)


def publish(event: dict[str, Any]) -> dict[str, Any]:
    response = post_event(event)
    assert response.status_code == 202, response.text
    return response.json()


# ---------- Cassandra ----------


_cluster = None
_session = None


def cassandra():
    """Сессия драйвера с чтением QUORUM: проверки видят то, что consumer записал с QUORUM."""
    global _cluster, _session
    if _session is None:
        from cassandra import ConsistencyLevel
        from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
        from cassandra.policies import DCAwareRoundRobinPolicy, ExponentialReconnectionPolicy, TokenAwarePolicy

        profile = ExecutionProfile(
            load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
            consistency_level=ConsistencyLevel.QUORUM,
            request_timeout=15,
        )
        _cluster = Cluster(
            CASSANDRA_CONTACT_POINTS,
            protocol_version=5,
            execution_profiles={EXEC_PROFILE_DEFAULT: profile},
            reconnection_policy=ExponentialReconnectionPolicy(1.0, 5.0),
            connect_timeout=5,
        )
        _session = _cluster.connect(KEYSPACE)
    return _session


def cluster():
    cassandra()
    return _cluster


def cql(query: str, params: tuple = ()) -> list:
    return list(cassandra().execute(query, params))


def inventory_row(product_id: str, zone_id: str):
    rows = cql(
        "SELECT * FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s", (product_id, zone_id)
    )
    return rows[0] if rows else None


def product_rows(product_id: str) -> list:
    return cql("SELECT * FROM inventory_by_product WHERE product_id = %s", (product_id,))


def zone_rows(zone_id: str) -> list:
    return cql("SELECT * FROM inventory_by_zone WHERE zone_id = %s", (zone_id,))


def history(product_id: str) -> list:
    return cql("SELECT * FROM event_history_by_product WHERE product_id = %s", (product_id,))


def processed_outcome(event_id: str) -> str | None:
    rows = cql("SELECT outcome FROM processed_events WHERE event_id = %s", (uuid.UUID(event_id),))
    return rows[0].outcome if rows else None


def wait_processed(event_id: str, timeout: float = 30) -> str:
    """Ждёт отметку processed_events: событие применено или проигнорировано как устаревшее."""
    return wait_until(lambda: processed_outcome(event_id), timeout=timeout, what=f"event {event_id} processed")


def publish_and_wait(event: dict[str, Any], timeout: float = 30) -> dict[str, Any]:
    result = publish(event)
    result["outcome"] = wait_processed(result["event_id"], timeout)
    return result


# ---------- Kafka ----------


def committed_offsets() -> dict[int, int]:
    from confluent_kafka import ConsumerGroupTopicPartitions, TopicPartition
    from confluent_kafka.admin import AdminClient

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    partitions = admin.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    request = [ConsumerGroupTopicPartitions(GROUP, [TopicPartition(TOPIC, p) for p in partitions])]
    result = admin.list_consumer_group_offsets(request)[GROUP].result(timeout=10)
    return {tp.partition: tp.offset for tp in result.topic_partitions}


def end_offsets() -> dict[int, int]:
    from confluent_kafka import TopicPartition
    from confluent_kafka.admin import AdminClient, OffsetSpec

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    partitions = admin.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions
    futures = admin.list_offsets({TopicPartition(TOPIC, p): OffsetSpec.latest() for p in partitions})
    return {tp.partition: f.result(timeout=10).offset for tp, f in futures.items()}


def wait_consumed(partition: int, offset: int, timeout: float = 30) -> None:
    """Ждёт, пока consumer закоммитит offset дальше сообщения partition/offset (т.е. обработает его)."""
    wait_until(
        lambda: committed_offsets().get(partition, -1) > offset,
        timeout=timeout,
        what=f"committed offset of partition {partition} beyond {offset}",
    )


def produce_raw(value: bytes, key: bytes | None = None) -> tuple[int, int]:
    from confluent_kafka import Producer

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "acks": "all"})
    delivered: dict[str, Any] = {}
    producer.produce(TOPIC, key=key, value=value, on_delivery=lambda err, msg: delivered.update(err=err, msg=msg))
    producer.flush(15)
    assert delivered.get("err") is None and "msg" in delivered, delivered
    return delivered["msg"].partition(), delivered["msg"].offset()


def read_message(partition: int, offset: int):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": uid("it-reader"), "enable.auto.commit": False}
    )
    try:
        consumer.assign([TopicPartition(TOPIC, partition, offset)])
        msg = wait_until(lambda: consumer.poll(1.0), timeout=15, what=f"message {partition}/{offset}")
        assert msg.error() is None and msg.offset() == offset
        return msg
    finally:
        consumer.close()


class DlqReader:
    """Читает warehouse-events-dlq с позиции на момент создания; найденные записи накапливаются."""

    def __init__(self):
        from confluent_kafka import Consumer, TopicPartition
        from confluent_kafka.admin import AdminClient, OffsetSpec

        admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
        partitions = admin.list_topics(DLQ_TOPIC, timeout=10).topics[DLQ_TOPIC].partitions
        ends = admin.list_offsets({TopicPartition(DLQ_TOPIC, p): OffsetSpec.latest() for p in partitions})
        self._consumer = Consumer(
            {"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS, "group.id": uid("it-dlq"), "enable.auto.commit": False}
        )
        self._consumer.assign([TopicPartition(DLQ_TOPIC, tp.partition, f.result(10).offset) for tp, f in ends.items()])
        self.records: list[dict[str, Any]] = []

    def find(self, predicate: Callable[[dict[str, Any]], bool], timeout: float = 30) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for record in self.records:
                if predicate(record):
                    return record
            msg = self._consumer.poll(0.5)
            if msg is not None and msg.error() is None:
                record = json.loads(msg.value())
                record["_dlq"] = {"partition": msg.partition(), "offset": msg.offset(), "key": msg.key()}
                self.records.append(record)
        raise AssertionError(f"no matching DLQ record within {timeout}s; seen {len(self.records)} records")

    def close(self) -> None:
        self._consumer.close()


@pytest.fixture(scope="session")
def dlq():
    reader = DlqReader()
    yield reader
    reader.close()


# ---------- метрики ----------


def scrape(url: str = CONSUMER_URL) -> dict[tuple[str, tuple], float]:
    """Метрики /metrics: {(имя, ((метка, значение), ...)): значение}."""
    from prometheus_client.parser import text_string_to_metric_families

    response = requests.get(f"{url}/metrics", timeout=10)
    response.raise_for_status()
    samples = {}
    for family in text_string_to_metric_families(response.text):
        for s in family.samples:
            samples[(s.name, tuple(sorted(s.labels.items())))] = s.value
    return samples


def metric_sum(samples: dict, name: str, **labels: str) -> float:
    return sum(v for (n, lbls), v in samples.items() if n == name and all((k, labels[k]) in lbls for k in labels))


def prom_query(expr: str) -> list[dict]:
    response = requests.get(f"{PROMETHEUS_URL}/api/v1/query", params={"query": expr}, timeout=10)
    response.raise_for_status()
    return response.json()["data"]["result"]


def prom_value(expr: str) -> float | None:
    result = prom_query(expr)
    return float(result[0]["value"][1]) if result else None
