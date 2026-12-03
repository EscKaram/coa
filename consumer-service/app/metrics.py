"""Метрики Prometheus (пункт 9). Отдаются на GET /metrics (http_server.py).

Обязательные по заданию (consumer_lag объявлен в lag.py — его отдаёт и lag exporter):
- events_processed_total{event_type,outcome}       counter: обработанные события; outcome = APPLIED |
                                                   DUPLICATE | IGNORED_STALE | DLQ;
- event_processing_duration_seconds{event_type}    histogram: от получения сообщения до commit offset;
- cassandra_write_errors_total{error_type}         counter: неудачные попытки записи batch в Cassandra.
"""

from prometheus_client import Counter, Gauge, Histogram, disable_created_metrics

from whcommon.catalog import EVENT_TYPES

from .errors import DLQ_ERROR_CODES

# Без служебных серий *_created: они не нужны дашборду и удваивают число серий у счётчиков.
disable_created_metrics()

OUTCOMES = ("APPLIED", "DUPLICATE", "IGNORED_STALE", "DLQ")
KNOWN_WRITE_ERRORS = ("WriteTimeout", "Unavailable", "NoHostAvailable", "OperationTimedOut", "WriteFailure")

EVENTS_PROCESSED = Counter(
    "events_processed", "Events handled by the consumer, by event type and outcome", ["event_type", "outcome"]
)
EVENT_DURATION = Histogram(
    "event_processing_duration_seconds",
    "Time to process one event: from poll to offset commit, seconds",
    ["event_type"],
    buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0),
)
CASSANDRA_WRITE_ERRORS = Counter(
    "cassandra_write_errors", "Failed Cassandra batch write attempts, by driver exception", ["error_type"]
)
CASSANDRA_READ_ERRORS = Counter("cassandra_read_errors", "Failed Cassandra reads, by driver exception", ["error_type"])
DLQ_MESSAGES = Counter("dlq_messages", "Events sent to the dead letter topic, by error code", ["error_code"])
PROCESSING_RETRIES = Counter(
    "event_processing_retries", "Events returned to the same offset after a transient failure", ["source"]
)
OFFSET_COMMIT_ERRORS = Counter("offset_commit_errors", "Failed synchronous offset commits")
ASSIGNED_PARTITIONS = Gauge("consumer_assigned_partitions", "Partitions assigned to this consumer instance")
DEPENDENCY_UP = Gauge("consumer_dependency_up", "1 if the dependency check passes", ["dependency"])
HEALTHY = Gauge("consumer_healthy", "1 if /health returns 200")
CONSISTENCY_LEVEL = Gauge(
    "cassandra_consistency_level_info", "Consistency levels used by the consumer (value is always 1)", ["operation", "level"]
)


def init_consumer_series(read_cl: str, write_cl: str) -> None:
    """Серии с нулями с самого старта: панели и increase() работают до первого события и первой ошибки."""
    for event_type in EVENT_TYPES:
        EVENT_DURATION.labels(event_type=event_type)
        for outcome in OUTCOMES:
            EVENTS_PROCESSED.labels(event_type=event_type, outcome=outcome)
    for error_type in KNOWN_WRITE_ERRORS:
        CASSANDRA_WRITE_ERRORS.labels(error_type=error_type)
    for code in DLQ_ERROR_CODES:
        DLQ_MESSAGES.labels(error_code=code)
    CONSISTENCY_LEVEL.labels(operation="read", level=read_cl).set(1)
    CONSISTENCY_LEVEL.labels(operation="write", level=write_cl).set(1)
