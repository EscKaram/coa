"""Consumer Service: цикл обработки warehouse-events, /metrics и /health на HTTP_PORT (8080).

/health — 200, если одновременно:
  - kafka: лаг группы удалось получить от брокера не позднее 15 с назад;
  - consumer_group: consumer в группе и ему назначены партиции;
  - consumer_loop: цикл обработки вызывал poll() не позднее 120 с назад;
  - cassandra: проверочное чтение с уровнем записи (QUORUM) прошло не позднее 15 с назад.
Иначе 503 с описанием проверок. Проверки Kafka и Cassandra выполняет фоновый поток раз в LAG_INTERVAL_SECONDS,
поэтому сам запрос /health ничего не ждёт.
"""

import logging
import signal
import sys
import threading
import time
from typing import Any

from whcommon.catalog import load_catalog
from whcommon.logging_setup import setup_logging

from . import metrics
from .config import Settings
from .consumer import EventConsumer
from .decoder import Decoder
from .dlq import DlqPublisher
from .http_server import start_http_server
from .lag import LAG_COLLECTION_ERRORS, LagCollector
from .registry import SchemaRegistryClient
from .repository import CassandraRepository

logger = logging.getLogger("consumer.main")

CHECK_MAX_AGE_S = 15
LOOP_MAX_IDLE_S = 120


class Monitor(threading.Thread):
    """Фоновые проверки: лаг (Kafka) и доступность Cassandra с QUORUM."""

    def __init__(self, settings: Settings, lag: LagCollector, repo: CassandraRepository | None):
        super().__init__(name="monitor", daemon=True)
        self._interval = settings.lag_interval_s
        self._lag = lag
        self._repo = repo
        self._stop = threading.Event()
        self.cassandra_ok_at: float | None = None
        self.cassandra_error: str | None = None
        self.kafka_error: str | None = None

    def run(self) -> None:
        while not self._stop.is_set():
            try:
                self._lag.collect()
                self.kafka_error = None
            except Exception as exc:  # noqa: BLE001
                LAG_COLLECTION_ERRORS.inc()
                self.kafka_error = f"{type(exc).__name__}: {exc}"
            if self._repo is not None:
                try:
                    self._repo.probe()
                    self.cassandra_ok_at = time.monotonic()
                    self.cassandra_error = None
                except Exception as exc:  # noqa: BLE001
                    self.cassandra_error = f"{type(exc).__name__}: {exc}"
            self._stop.wait(self._interval)

    def stop(self) -> None:
        self._stop.set()

    def cassandra_ok(self) -> bool:
        return self.cassandra_ok_at is not None and time.monotonic() - self.cassandra_ok_at <= CHECK_MAX_AGE_S


def main() -> int:
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    metrics.init_consumer_series(settings.cassandra_read_consistency, settings.cassandra_write_consistency)

    repo = CassandraRepository.connect_with_retry(settings)
    registry = SchemaRegistryClient(settings.schema_registry_url, settings.topic)
    decoder = Decoder(registry, load_catalog(settings.schema_dir))
    dlq = DlqPublisher(settings)
    consumer = EventConsumer(settings, repo, decoder, dlq)
    lag = LagCollector(settings)
    monitor = Monitor(settings, lag, repo)
    monitor.start()

    def health() -> tuple[bool, dict[str, Any]]:
        loop_idle = time.monotonic() - consumer.last_poll
        checks = {
            "kafka": lag.kafka_ok(CHECK_MAX_AGE_S),
            "consumer_group": consumer.running and bool(consumer.assignment),
            "consumer_loop": consumer.running and loop_idle <= LOOP_MAX_IDLE_S,
            "cassandra": monitor.cassandra_ok(),
        }
        ok = all(checks.values())
        metrics.HEALTHY.set(1 if ok else 0)
        metrics.DEPENDENCY_UP.labels(dependency="kafka").set(int(checks["kafka"] and checks["consumer_group"]))
        metrics.DEPENDENCY_UP.labels(dependency="cassandra").set(int(checks["cassandra"]))
        details = {
            "checks": checks,
            "group": settings.consumer_group,
            "topic": settings.topic,
            "assigned_partitions": sorted(consumer.assignment),
            "consumer_lag": lag.last_lag,
            "cassandra_live_hosts": repo.live_hosts(),
            "consistency": {"read": settings.cassandra_read_consistency, "write": settings.cassandra_write_consistency},
        }
        errors = {"kafka": monitor.kafka_error, "cassandra": monitor.cassandra_error}
        if any(errors.values()):
            details["errors"] = {k: v for k, v in errors.items() if v}
        return ok, details

    server = start_http_server(settings.http_port, health)

    def shutdown(signum: int, _frame: Any) -> None:
        logger.info("shutdown requested", extra={"signal": signal.Signals(signum).name})
        consumer.stop()

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)
    try:
        consumer.run()
    finally:
        monitor.stop()
        dlq.close()
        repo.close()
        server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
