"""Однократная инициализация (контейнер warehouse-init): топики Kafka и схемы в Schema Registry.

Идемпотентно: повторный запуск ничего не меняет и только проверяет, что конфигурация совпадает.
1. Ждёт, пока в кластере появятся KAFKA_EXPECTED_BROKERS брокеров.
2. Создаёт топики warehouse-events и warehouse-events-dlq; проверяет фактическую конфигурацию существующих.
3. Для каждого типа события (субъект <topic>-<namespace>.<name>, TopicRecordNameStrategy) ставит режим
   совместимости BACKWARD и регистрирует файлы schemas/<type>.v<N>.avsc по возрастанию N. Перед регистрацией
   новой версии Schema Registry проверяет её совместимость с уже зарегистрированными; несовместимая схема
   останавливает инициализацию. После регистрации проверяется, что Schema Registry присвоил версию N.
"""

import logging
import sys
import time

import httpx
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic

from whcommon.catalog import load_catalog, subject_for
from whcommon.logging_setup import setup_logging

from .config import Settings

logger = logging.getLogger("wms.bootstrap")

SR_CONTENT_TYPE = "application/vnd.schemaregistry.v1+json"


def wait_for_brokers(admin: AdminClient, expected: int, timeout_s: int = 180) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            brokers = admin.list_topics(timeout=5).brokers
            if len(brokers) >= expected:
                logger.info("kafka brokers available", extra={"brokers": sorted(brokers)})
                return
            logger.info("waiting for kafka brokers", extra={"available": len(brokers), "expected": expected})
        except Exception as exc:  # noqa: BLE001 — любая ошибка до готовности кластера повторяется
            logger.info("waiting for kafka", extra={"error": str(exc)})
        if time.monotonic() > deadline:
            raise TimeoutError("kafka brokers did not become available")
        time.sleep(2)


def ensure_topic(admin: AdminClient, name: str, partitions: int, rf: int, min_isr: int, retention_ms: int) -> None:
    if name not in admin.list_topics(timeout=10).topics:
        topic = NewTopic(
            name,
            num_partitions=partitions,
            replication_factor=rf,
            config={
                "min.insync.replicas": str(min_isr),
                "retention.ms": str(retention_ms),
                "cleanup.policy": "delete",
            },
        )
        try:
            admin.create_topics([topic])[name].result(timeout=30)
            logger.info("topic created", extra={"topic": name})
        except Exception as exc:  # noqa: BLE001
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
        time.sleep(1)

    metadata = admin.list_topics(name, timeout=10).topics[name]
    actual_rf = min(len(p.replicas) for p in metadata.partitions.values())
    resource = ConfigResource(ConfigResource.Type.TOPIC, name)
    config = admin.describe_configs([resource])[resource].result(timeout=10)
    actual_min_isr = int(config["min.insync.replicas"].value)
    logger.info(
        "topic configuration",
        extra={
            "topic": name,
            "partitions": len(metadata.partitions),
            "replication_factor": actual_rf,
            "min_insync_replicas": actual_min_isr,
            "retention_ms": int(config["retention.ms"].value),
        },
    )
    if len(metadata.partitions) < partitions or actual_rf < rf or actual_min_isr < min_isr:
        raise RuntimeError(f"topic {name} exists with weaker configuration than required")


def wait_for_registry(client: httpx.Client, timeout_s: int = 180) -> None:
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            client.get("/subjects").raise_for_status()
            return
        except httpx.HTTPError as exc:
            if time.monotonic() > deadline:
                raise
            logger.info("waiting for schema registry", extra={"error": str(exc)})
            time.sleep(2)


def register_schemas(client: httpx.Client, s: Settings) -> None:
    catalog = load_catalog(s.schema_dir)
    existing_subjects = set(client.get("/subjects").json())
    for event_type, versions in catalog.items():
        first = versions[1]
        subject = subject_for(s.topic, first.full_name)
        client.put(f"/config/{subject}", json={"compatibility": "BACKWARD"}).raise_for_status()
        for version in sorted(versions):
            schema_file = versions[version]
            body = {"schema": schema_file.text}
            lookup = client.post(f"/subjects/{subject}", json=body)
            if lookup.status_code == 200:
                registered = lookup.json()
            else:
                if subject in existing_subjects:
                    check = client.post(f"/compatibility/subjects/{subject}/versions/latest", json=body)
                    check.raise_for_status()
                    if not check.json().get("is_compatible"):
                        raise RuntimeError(
                            f"{schema_file.path.name} is not BACKWARD compatible with {subject}: {check.json()}"
                        )
                client.post(f"/subjects/{subject}/versions", json=body).raise_for_status()
                existing_subjects.add(subject)
                registered = client.post(f"/subjects/{subject}", json=body).json()
            if registered["version"] != version:
                raise RuntimeError(
                    f"{schema_file.path.name}: Schema Registry assigned version {registered['version']} to {subject}, "
                    f"expected {version}; the subject history differs from schemas/ (docker compose down -v resets it)"
                )
            logger.info(
                "schema registered",
                extra={
                    "event_type": event_type,
                    "file": schema_file.path.name,
                    "subject": subject,
                    "version": registered["version"],
                    "schema_id": registered["id"],
                },
            )
        state = {
            "versions": client.get(f"/subjects/{subject}/versions").json(),
            "compatibility": client.get(f"/config/{subject}").json().get("compatibilityLevel"),
        }
        logger.info("schema subject state", extra={"subject": subject, **state})


def main() -> int:
    s = Settings.from_env()
    setup_logging(s.log_level)
    admin = AdminClient({"bootstrap.servers": s.kafka_bootstrap_servers})
    wait_for_brokers(admin, s.expected_brokers)
    ensure_topic(
        admin, s.topic, s.topic_partitions, s.topic_replication_factor, s.topic_min_insync_replicas, s.topic_retention_ms
    )
    ensure_topic(
        admin, s.dlq_topic, s.dlq_partitions, s.topic_replication_factor, s.topic_min_insync_replicas, s.dlq_retention_ms
    )
    with httpx.Client(base_url=s.schema_registry_url, headers={"Content-Type": SR_CONTENT_TYPE}, timeout=10) as client:
        wait_for_registry(client)
        register_schemas(client, s)
    logger.info("warehouse bootstrap finished")
    return 0


if __name__ == "__main__":
    sys.exit(main())
