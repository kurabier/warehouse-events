-- Таблицы спроектированы под запросы: одна таблица = один сценарий чтения.
-- Keyspace создаёт сам раннер миграций (NetworkTopologyStrategy, RF из переменной окружения).

-- Запрос: остаток товара в конкретной зоне
--   SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
-- Partition key = (product_id, zone_id): каждая пара товар+зона — маленькая отдельная партиция,
-- чтение и запись идут ровно в одну партицию.
-- last_event_ts — время последнего применённого события для этой пары (защита от событий не по порядку).
CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id     text,
    zone_id        text,
    available      int,
    reserved       int,
    last_event_ts  timestamp,
    last_event_id  text,
    updated_at     timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

-- Запрос: суммарный остаток товара по всем зонам
--   SELECT * FROM inventory_by_product WHERE product_id = ?;
-- Денормализованный агрегат: хранится готовая сумма, чтобы не обходить все зоны при чтении.
CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id       text,
    total_available  int,
    total_reserved   int,
    updated_at       timestamp,
    PRIMARY KEY (product_id)
);

-- Запрос: все товары в зоне
--   SELECT * FROM inventory_by_zone WHERE zone_id = ?;
-- Partition key = zone_id (все товары зоны в одной партиции),
-- clustering key = product_id (уникальность строки и сортировка внутри зоны).
CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id     text,
    product_id  text,
    available   int,
    reserved    int,
    updated_at  timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

-- Запрос: заказ по id
CREATE TABLE IF NOT EXISTS orders (
    order_id       text,
    status         text,
    items          list<frozen<tuple<text, text, int>>>,  -- (product_id, zone_id, quantity)
    last_event_ts  timestamp,
    updated_at     timestamp,
    PRIMARY KEY (order_id)
);

-- Запрос: история событий по товару, свежие сверху (аудит)
--   SELECT * FROM event_history_by_product WHERE product_id = ?;
CREATE TABLE IF NOT EXISTS event_history_by_product (
    product_id      text,
    event_ts        timestamp,
    event_id        text,
    event_type      text,
    zone_id         text,
    to_zone_id      text,
    quantity        int,
    order_id        text,
    schema_version  int,
    PRIMARY KEY ((product_id), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);

-- Идемпотентность: уже обработанные event_id.
-- Пишется в том же LOGGED BATCH, что и изменения остатков, поэтому
-- «остаток изменён, а событие не отмечено» невозможно.
-- TTL 7 дней: дубликаты из Kafka приходят в пределах минут/часов, хранить вечно незачем.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id         text,
    event_type       text,
    status           text,
    kafka_partition  int,
    kafka_offset     bigint,
    processed_at     timestamp,
    PRIMARY KEY (event_id)
) WITH default_time_to_live = 604800;
