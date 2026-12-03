# Сборка из корня репозитория: docker build -f consumer-service/Dockerfile .
# Один образ — три процесса: consumer (app.main), миграции Cassandra (app.migrate), lag exporter (app.lag_exporter).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/srv \
    SCHEMA_DIR=/srv/schemas \
    MIGRATIONS_DIR=/srv/migrations \
    HTTP_PORT=8080

WORKDIR /srv

COPY consumer-service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas ./schemas
COPY common/whcommon ./whcommon
COPY consumer-service/migrations ./migrations
COPY consumer-service/app ./app

RUN useradd --system --no-create-home appuser
USER appuser

EXPOSE 8080

HEALTHCHECK --interval=5s --timeout=4s --start-period=30s --retries=6 \
    CMD python -c "import os, urllib.request; urllib.request.urlopen(f'http://127.0.0.1:{os.environ[\"HTTP_PORT\"]}/health', timeout=3)" || exit 1

CMD ["python", "-m", "app.main"]
