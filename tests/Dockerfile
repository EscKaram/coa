# Сборка из корня репозитория (docker compose --profile test build tests).
FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/srv/consumer SCHEMA_DIR=/srv/consumer/schemas
WORKDIR /tests
COPY tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# Код consumer нужен модульным тестам логики обработки (tests/unit).
COPY schemas /srv/consumer/schemas
COPY common/whcommon /srv/consumer/whcommon
COPY consumer-service/app /srv/consumer/app
COPY tests .
ENTRYPOINT ["pytest"]
CMD ["-v", "-m", "not node_down and not node_back and not quorum_lost and not quorum_back and not consumer_stopped and not consumer_restarted"]
