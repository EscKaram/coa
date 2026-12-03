"""WMS Service: HTTP API для складских событий и генератор потока операций.

POST /api/v1/events            — опубликовать событие (тип — поле event_type), ответ 202 с partition/offset
GET  /api/v1/schemas           — версии схем каждого типа события в Schema Registry
GET  /api/v1/generator         — состояние генератора; POST .../start, .../stop — включить/выключить
GET  /health                   — 200, если топик доступен в Kafka, иначе 503
"""

import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated

import uvicorn
from fastapi import Body, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from whcommon.logging_setup import setup_logging

from .config import Settings
from .generator import Generator
from .models import PublishResponse, WarehouseEventIn
from .publisher import EventPublisher, PublishError, SchemaValidationError

logger = logging.getLogger("wms.api")
settings = Settings.from_env()


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging(settings.log_level)
    publisher = EventPublisher.create_with_retry(settings)
    generator = Generator(publisher, settings.generator_rate, settings.generator_seed)
    app.state.publisher = publisher
    app.state.generator = generator
    if settings.generator_enabled:
        generator.start()
    yield
    generator.stop()
    publisher.close()


app = FastAPI(title="WMS Service", version="1.0.0", lifespan=lifespan)


@app.exception_handler(SchemaValidationError)
async def _schema_error(_: Request, exc: SchemaValidationError) -> JSONResponse:
    return JSONResponse(status_code=422, content={"detail": exc.details})


EXAMPLE = {
    "event_type": "PRODUCT_RECEIVED",
    "product_id": "SKU-001",
    "zone_id": "ZONE-A",
    "quantity": 100,
    "supplier_id": "SUP-001",
}


@app.post("/api/v1/events", status_code=202, response_model=PublishResponse)
def publish_event(request: Request, event: Annotated[WarehouseEventIn, Body(examples=[EXAMPLE])]) -> PublishResponse:
    publisher: EventPublisher = request.app.state.publisher
    event_id = str(event.event_id or uuid.uuid4())
    timestamp = event.timestamp or datetime.now(timezone.utc)
    record = event.to_record(event_id, timestamp)
    key = event.partition_key()
    try:
        result = publisher.publish(event.event_type, record, key, event.schema_version)
    except PublishError as exc:
        raise HTTPException(status_code=503, detail=f"event was not written to Kafka: {exc}") from exc
    logger.info(
        "event published",
        extra={
            "event_id": event_id,
            "event_type": event.event_type,
            "key": key,
            "partition": result.partition,
            "offset": result.offset,
            "schema_version": result.schema.version,
        },
    )
    return PublishResponse(
        event_id=event_id,
        event_type=event.event_type,
        timestamp=timestamp,
        topic=result.topic,
        partition=result.partition,
        offset=result.offset,
        key=key,
        schema_subject=result.schema.subject,
        schema_version=result.schema.version,
        schema_id=result.schema.schema_id,
    )


@app.get("/api/v1/schemas")
def schemas(request: Request) -> dict:
    return request.app.state.publisher.schemas.summary()


@app.get("/api/v1/generator")
def generator_status(request: Request) -> dict:
    return request.app.state.generator.status()


@app.post("/api/v1/generator/start")
def generator_start(request: Request) -> dict:
    request.app.state.generator.start()
    return request.app.state.generator.status()


@app.post("/api/v1/generator/stop")
def generator_stop(request: Request) -> dict:
    request.app.state.generator.stop()
    return request.app.state.generator.status()


@app.get("/health")
def health(request: Request) -> JSONResponse:
    ok = request.app.state.publisher.is_ready()
    return JSONResponse(status_code=200 if ok else 503, content={"status": "UP" if ok else "DOWN", "kafka": ok})


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=settings.http_port, log_config=None)
