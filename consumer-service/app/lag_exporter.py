"""Отдельный процесс, который отдаёт consumer_lag группы warehouse-state-consumer на /metrics.

Consumer сам отдаёт consumer_lag, но остановленный consumer метрик не отдаёт. Этот процесс (тот же код
lag.py, контейнер consumer-lag-exporter) продолжает показывать лаг, пока consumer остановлен, — на нём
срабатывает алерт ConsumerLagHigh (сценарий 7). На дашборде серии обоих источников объединяются
max by (partition): значения совпадают, потому что оба читают один и тот же закоммиченный offset из Kafka.
"""

import logging
import signal
import sys
import threading
import time
from typing import Any

from whcommon.logging_setup import setup_logging

from .config import Settings
from .http_server import start_http_server
from .lag import LAG_COLLECTION_ERRORS, LagCollector

logger = logging.getLogger("lag_exporter")


def main() -> int:
    settings = Settings.from_env()
    setup_logging(settings.log_level)
    lag = LagCollector(settings)
    stop = threading.Event()

    def health() -> tuple[bool, dict[str, Any]]:
        ok = lag.kafka_ok(15)
        return ok, {"group": settings.consumer_group, "topic": settings.topic, "consumer_lag": lag.last_lag}

    server = start_http_server(settings.http_port, health)
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    logger.info("lag exporter started", extra={"group": settings.consumer_group, "topic": settings.topic})
    while not stop.is_set():
        started = time.monotonic()
        try:
            lag.collect()
        except Exception as exc:  # noqa: BLE001
            LAG_COLLECTION_ERRORS.inc()
            logger.warning("lag collection failed", extra={"error": f"{type(exc).__name__}: {exc}"})
        stop.wait(max(0.0, settings.lag_interval_s - (time.monotonic() - started)))
    server.shutdown()
    return 0


if __name__ == "__main__":
    sys.exit(main())
