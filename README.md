![](https://i.pinimg.com/736x/30/69/53/306953fe6a8bbf6726299841170fd084.jpg)

# Системно-ориентированная архитектура — домашние задания

Репозиторий с домашними заданиями по курсу «Системно-ориентированная архитектура» (ВШЭ).

Каждое задание лежит в отдельной ветке. В `main` только этот файл.

| ДЗ | Ветка | Тема |
|---|---|---|
| 1 | [`hw1`](../../tree/hw1) | Архитектура маркетплейса: C4 Container диаграмма, домены, владение данными, каркас `catalog-service` |
| 2 | [`hw2`](../../tree/hw2) | Marketplace: OpenAPI + CRUD, кодогенерация, PostgreSQL + Flyway, бизнес-логика заказов, JWT, роли |
| 3 | [`hw3`](../../tree/hw3) | Flight Booking: два микросервиса, gRPC-контракт и кодогенерация, PostgreSQL + Flyway, кеш в Redis Sentinel, retry и circuit breaker |
| 4 | [`hw4`](../../tree/hw4) | Notification Platform: требования, ASR, архитектурные вопросы и риски; RFC о гарантированной доставке с кросс-канальным failover (C4, sequence-диаграммы, расчёт нагрузки) |
| 5 | [`hw5`](../../tree/hw5) | Online Cinema: Kafka (2 брокера, Avro + Schema Registry), продюсер с генератором событий, ClickHouse Kafka Engine, сервис агрегации (DAU, конверсия, retention) с выгрузкой в PostgreSQL, Grafana с когортной heatmap, экспорт в S3 (MinIO) |
| 6 | [`hw6`](../../tree/hw6) | Smart Warehouse: состояние склада из потока событий Kafka (Avro + Schema Registry, эволюция схемы v1 → v2), consumer с at-least-once, идемпотентностью, обработкой событий вне порядка и DLQ, кластер Cassandra из 3 нод (RF=3, QUORUM), денормализованные таблицы и logged batch, Prometheus + Grafana, алерт по consumer lag |

Условие задания и инструкция по запуску находятся в `README.md` соответствующей ветки. ДЗ 4 — проектный документ без запускаемого кода.

```bash
git checkout hw6
```
