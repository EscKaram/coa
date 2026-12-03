-- Keyspace состояния склада. NetworkTopologyStrategy: число реплик задаётся для каждого датацентра;
-- dc1 — имя датацентра нод (CASSANDRA_DC в docker-compose.yml). RF=3: каждая строка хранится на всех трёх
-- нодах, QUORUM = 2 ноды, поэтому запись и чтение с QUORUM переживают потерю одной ноды.
CREATE KEYSPACE IF NOT EXISTS warehouse
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}
  AND durable_writes = true;
