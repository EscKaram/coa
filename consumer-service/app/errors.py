"""Классы ошибок обработки события. От класса зависит, что consumer делает с событием.

- EventRejected: событие нельзя обработать никогда (битое, невалидное, нарушает бизнес-правило).
  Повтор не поможет, поэтому событие уходит в DLQ, а offset коммитится — consumer идёт дальше.
- TransientError: временно недоступна инфраструктура (Cassandra, Schema Registry, Kafka для DLQ).
  Событие корректно и должно быть применено, поэтому оно не уходит в DLQ и offset не коммитится:
  consumer повторяет обработку этого же сообщения с паузой.
"""

from typing import Any

# Все коды ошибок DLQ: серии dlq_messages_total{error_code} создаются с нулём заранее (metrics.py), иначе
# increase() в Prometheus не учитывает первое событие с новым кодом.
DLQ_ERROR_CODES = (
    "DESERIALIZATION_ERROR",
    "UNKNOWN_SCHEMA",
    "UNKNOWN_EVENT_TYPE",
    "VALIDATION_ERROR",
    "INSUFFICIENT_STOCK",
    "INSUFFICIENT_RESERVED",
    "ORDER_NOT_FOUND",
    "ORDER_ALREADY_EXISTS",
    "ORDER_STATE_CONFLICT",
    "CAPACITY_EXCEEDED",
    "CASSANDRA_WRITE_REJECTED",
    "PROCESSING_ERROR",
)


class EventRejected(Exception):
    def __init__(
        self, code: str, reason: str, details: dict[str, Any] | None = None, stacktrace: str | None = None
    ):
        super().__init__(reason)
        self.code = code
        self.reason = reason
        self.details = details or {}
        self.stacktrace = stacktrace


class DeserializationError(EventRejected):
    def __init__(self, reason: str, details: dict[str, Any] | None = None, code: str = "DESERIALIZATION_ERROR"):
        super().__init__(code, reason, details)


class ValidationError(EventRejected):
    def __init__(self, reason: str, field: str | None = None, value: Any = None):
        details = {"field": field, "value": value} if field else {}
        super().__init__("VALIDATION_ERROR", reason, details)


class DomainError(EventRejected):
    """Нарушение бизнес-правила: INSUFFICIENT_STOCK, ORDER_NOT_FOUND, CAPACITY_EXCEEDED и т.д."""


class TransientError(Exception):
    def __init__(self, reason: str, source: str):
        super().__init__(reason)
        self.reason = reason
        self.source = source
