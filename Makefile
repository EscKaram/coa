.PHONY: up down reset ps logs test unit test-cluster test-lag nodetool cqlsh dlq cl-demo

COMPOSE = docker compose
TESTS = $(COMPOSE) --profile test run --rm

# Сборка и запуск всей системы (то же, что docker compose up --build, но в фоне с ожиданием healthcheck).
up:
	$(COMPOSE) up --build -d --wait

down:
	$(COMPOSE) down

# Остановить и удалить все данные (Kafka, Schema Registry, Cassandra, Prometheus, Grafana).
reset:
	$(COMPOSE) down -v

ps:
	$(COMPOSE) ps -a

logs:
	$(COMPOSE) logs -f warehouse-consumer

# Интеграционные и модульные тесты п. 1–10 на работающей системе (поднимает её, если не запущена).
test:
	$(TESTS) --build tests

# Только модульные тесты логики обработки (без инфраструктуры).
unit:
	$(TESTS) --build --no-deps tests -v unit

# П. 8, сценарий 6: останавливает cassandra-2 (CL ONE/QUORUM/ALL, обработка без ноды), затем cassandra-3
# (QUORUM недоступен: событие ждёт, offset не коммитится), запускает ноды обратно и проверяет, что событие
# применено, а cassandra-2 догнала пропущенные записи. Ноды запускаются снова, даже если тесты упали.
test-cluster:
	$(COMPOSE) --profile test build tests
	$(TESTS) --no-deps tests -v -m cluster_before
	docker stop cassandra-2
	status=0; \
	$(TESTS) --no-deps tests -v -m node_down || status=1; \
	docker stop cassandra-3; \
	$(TESTS) --no-deps tests -v -m quorum_lost || status=1; \
	docker start cassandra-3; \
	$(TESTS) --no-deps tests -v -m quorum_back || status=1; \
	docker start cassandra-2; \
	$(TESTS) --no-deps tests -v -m node_back || status=1; \
	exit $$status

# П. 1 и 9, сценарий 7: останавливает consumer, проверяет рост лага, неизменность offset и алерт,
# запускает consumer и проверяет, что обработка продолжилась с закоммиченного offset и лаг упал.
test-lag:
	$(COMPOSE) --profile test build tests
	$(COMPOSE) stop warehouse-consumer
	$(TESTS) --no-deps tests -v -m consumer_stopped; status=$$?; \
		$(COMPOSE) start warehouse-consumer; \
		$(TESTS) --no-deps tests -v -m consumer_restarted || status=1; \
		exit $$status

nodetool:
	docker exec cassandra-1 nodetool status warehouse

cqlsh:
	docker exec -it cassandra-1 cqlsh -k warehouse

# Последние сообщения DLQ (JSON).
dlq:
	$(COMPOSE) exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 \
		--topic warehouse-events-dlq --from-beginning --timeout-ms 5000 --property print.key=true

# Сценарий 6, шаг 10: CL ONE / QUORUM / ALL при одной и двух остановленных нодах.
cl-demo:
	./scripts/consistency-levels.sh
