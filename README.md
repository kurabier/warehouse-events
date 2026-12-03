# Warehouse Events: Kafka + Cassandra

Event-driven система учёта склада. WMS Service публикует складские события в Kafka (Avro + Schema Registry), Consumer Service читает их и поддерживает текущее состояние склада в кластере Cassandra из трёх нод. Проблемные события уходят в DLQ, мониторинг через Prometheus и Grafana.

```
WMS Service (producer) ──Avro ──> Kafka: warehouse-events (3 партиции) ──> Consumer Service ──> Cassandra (3 ноды, RF=3)
                                       │                                      │
                               Schema Registry                                ├──> Kafka: warehouse-events-dlq
                                                                              └──> /metrics <── Prometheus <── Grafana
```

## Запуск

```bash
docker compose up -d --build
docker compose ps
docker compose logs -f consumer
```

Одна команда поднимает Kafka, создаёт топики, Schema Registry, три ноды Cassandra, consumer (миграции применяются при его старте), Prometheus и Grafana.

| Что | Адрес |
|---|---|
| Consumer: health / metrics | http://localhost:8000/health, http://localhost:8000/metrics |
| Grafana (дашборд Warehouse Consumer) | http://localhost:3000 |
| Prometheus, алерты | http://localhost:9090/alerts |
| Schema Registry | http://localhost:8081/subjects |

Отправка событий через producer:

```bash
docker compose run --rm producer send PRODUCT_RECEIVED --product SKU-001 --zone ZONE-A --qty 100
docker compose run --rm producer send PRODUCT_MOVED --product SKU-001 --zone ZONE-A --to-zone ZONE-B --qty 20
docker compose run --rm producer send ORDER_CREATED --order ORD-1 --item SKU-001:ZONE-A:15
docker compose run --rm producer send ORDER_COMPLETED --order ORD-1
docker compose run --rm producer scenario 1        # готовые сценарии защиты: 1, 2, 3, 4, 5, 6, 8
```

Запросы к Cassandra: `./scripts/cql.sh "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"`.

## Структура

```
docker-compose.yml
schemas/                      Avro-схемы событий (+ product_received_v2.avsc)
consumer/
  app/main.py                 цикл poll → обработка → commit, ретраи, DLQ, логи
  app/processor.py            бизнес-логика событий (без Kafka и Cassandra)
  app/cassandra_repo.py       чтение состояния и запись LOGGED BATCH
  app/migrations.py           раннер миграций при старте
  app/schemas.py              Avro + Schema Registry, обработка версий
  app/lag.py, metrics.py, http_server.py, dlq.py
  migrations/V1__..., V2__... CQL-миграции
  tests/                      unit-тесты логики и схем
producer/producer.py          WMS Service: send / scenario / schemas / generate
monitoring/                   Prometheus, алерты, Grafana (дашборд подключается автоматически)
scripts/                      cql.sh, dlq.sh, consistency-demo.sh, lag-demo.sh
```

## 1. Consumer и семантика at-least-once

- Consumer group: `warehouse-state-consumer`, `enable.auto.commit=false`.
- Порядок для каждого сообщения: **poll => обработка => запись в Cassandra (или в DLQ) => синхронный commit offset**. Offset не коммитится до обработки и не коммитится по таймеру.
- Если сервис упал после записи в Cassandra, но до коммита, после рестарта событие придёт снова. Это и есть at-least-once: дубликат возможен, потеря — нет. Дубликат отсекает идемпотентность (раздел 4).
- При рестарте чтение продолжается с последнего закоммиченного offset (`auto.offset.reset=earliest` действует только для новой группы).
- Ключ сообщения в Kafka — `product_id` (для заказов `order_id`). Все события одного товара попадают в одну партицию, а партицию в группе читает ровно один consumer. Поэтому события товара обрабатываются строго по очереди.
- Каждое событие логируется в JSON: `event_id`, `event_type`, `partition`, `offset`, `result`, `schema`, `duration_ms`.

## 2. Модель данных Cassandra

В Cassandra таблица проектируется под запрос: читать можно только по partition key (и префиксу clustering key), JOIN нет. Поэтому на каждый сценарий чтения своя таблица, данные дублируются (денормализация).

| Таблица | PRIMARY KEY | Запрос | Почему так |
|---|---|---|---|
| `inventory_by_product_zone` | `((product_id, zone_id))` | остаток товара в зоне | составной partition key: одна пара товар+зона = одна маленькая партиция, чтение и запись — ровно одна партиция. Здесь же `last_event_ts` для порядка событий |
| `inventory_by_product` | `(product_id)` | остаток товара по всем зонам | готовый агрегат: не нужно обходить все зоны при чтении |
| `inventory_by_zone` | `((zone_id), product_id)` | все товары в зоне | partition key `zone_id` — все товары зоны в одной партиции; clustering key `product_id` делает строку уникальной и сортирует внутри зоны |
| `orders` | `(order_id)` | заказ по id | статус и позиции заказа |
| `event_history_by_product` | `((product_id), event_ts, event_id)` DESC | история товара | аудит; новые события сверху; `event_id` в ключе, чтобы два события в одну миллисекунду не перезаписали друг друга |
| `processed_events` | `(event_id)` | было ли событие обработано | идемпотентность, TTL 7 дней |
| `schema_migrations` | `(version)` | применённые миграции | раннер миграций |

Почему не `inventory_by_product` с clustering key `zone_id` вместо отдельного агрегата: тогда «остаток по всем зонам» требовал бы суммировать строки на чтении. Задание просит отдельную агрегированную таблицу, и чтение агрегата становится одной строкой.

Миграции (`consumer/migrations/V<n>__<имя>.cql`) применяются автоматически при старте consumer: раннер создаёт keyspace, таблицу `schema_migrations` и выполняет новые файлы по порядку (как Flyway).

## 3. Обработка событий

| Событие | Изменение |
|---|---|
| PRODUCT_RECEIVED | available += q в зоне |
| PRODUCT_SHIPPED | available -= q в зоне |
| PRODUCT_MOVED | available -= q в зоне A, += q в зоне B |
| PRODUCT_RESERVED | available -= q, reserved += q |
| PRODUCT_RELEASED | reserved -= q, available += q |
| INVENTORY_COUNTED | available = counted_quantity |
| ORDER_CREATED | заказ CREATED, резерв по каждой позиции |
| ORDER_COMPLETED | заказ COMPLETED, reserved -= q (available не меняется) |

Обработка детерминирована: результат зависит только от события и текущего состояния. Шаги: прочитать текущие строки → посчитать **новые абсолютные значения** → записать.

Почему абсолютные значения, а не `counter += q`: повторная запись тех же чисел безопасна (ретрай после таймаута, доигрывание batchlog). Инкремент при повторе удвоился бы. Counter-таблицы Cassandra к тому же нельзя смешивать с обычными в одном batch, и они неидемпотентны.

Read-modify-write безопасен, потому что все события одного товара обрабатывает один consumer последовательно (ключ партиции `product_id`).

Бизнес-проверки: остаток и резерв не могут стать отрицательными (`INSUFFICIENT_STOCK`, `INSUFFICIENT_RESERVED`), завершить можно только существующий заказ в статусе CREATED.

## 4. Идемпотентность

- Перед обработкой consumer проверяет `event_id` в `processed_events`. Если он есть — результат `DUPLICATE`, состояние не меняется, offset коммитится.
- Отметка в `processed_events` пишется **в том же LOGGED BATCH**, что и изменения остатков. Поэтому невозможно «остаток изменился, а событие не отмечено» (тогда повтор удвоил бы остаток) и наоборот.
- TTL отметки 7 дней: дубли из Kafka приходят через секунды или часы после оригинала, хранить вечно незачем. Компромисс: дубль старше 7 дней не распознается.

## 5. Консистентность между таблицами

Одно событие → один `BatchStatement(BatchType.LOGGED)`: `inventory_by_product_zone`, `inventory_by_zone`, `inventory_by_product`, история, заказ и `processed_events`.

Logged batch: координатор сначала записывает batch в batchlog на других нодах, затем применяет мутации. Если координатор упал посередине, другая нода доиграет batch. Итог: либо применились все мутации, либо (после доигрывания) все. Частичного обновления таблиц не бывает.

Чего logged batch не даёт: изоляции. Читатель может на мгновение увидеть одну таблицу обновлённой, а другую ещё нет. Для склада это допустимо: важно, что состояние сходится.

## 6. События вне порядка

Подход: **timestamp с проверкой**. В `inventory_by_product_zone` хранится `last_event_ts` — время последнего применённого события для пары товар+зона. Если `event_timestamp` нового события меньше, событие игнорируется (`IGNORED_OUT_OF_ORDER`, отметка в `processed_events`). Для PRODUCT_MOVED проверяются обе зоны: если хоть одна новее, событие игнорируется целиком.

`event_timestamp` — время операции на складе, которое ставит WMS, а не время записи в Kafka.

Ограничения:
- Для дельта-событий игнорирование означает, что изменение теряется (в сценарии 4 приёмка 50 штук не учтена). Так требует задание. В реальной системе лучше версия сущности от источника или пересчёт состояния по журналу событий.
- События заказов имеют ключ `order_id` и могут лежать в другой партиции, чем события товара. Поэтому они проверяют порядок только по `orders.last_event_ts` и **не сдвигают** `last_event_ts` остатков. Иначе заказ, обработанный раньше приёмки из соседней партиции, заставил бы игнорировать саму приёмку.
- По той же причине при нескольких экземплярах consumer заказ может менять остаток товара, который в этот момент обрабатывает другой экземпляр. Решение для продакшена — оптимистичная блокировка через LWT (`UPDATE ... IF version = ?`). Здесь работает один экземпляр.

## 7. Dead Letter Queue

| Ошибка | Что делаем |
|---|---|
| Не Avro / не десериализуется | DLQ, `DESERIALIZATION_ERROR`, тело в base64 |
| Невалидное событие (quantity ≤ 0, пустые поля, from = to) | DLQ, `VALIDATION_ERROR` |
| Нарушение бизнес-правил (не хватает остатка, нет заказа) | DLQ, `INSUFFICIENT_STOCK`, `ORDER_NOT_FOUND` и т. д. |
| Неожиданная ошибка в коде | DLQ, `PROCESSING_ERROR` |
| Cassandra недоступна, таймаут | **не DLQ**: повтор с экспоненциальной паузой (до 10 с), offset не коммитится |

Логика: в DLQ уходит то, что не исправится повтором. Временный сбой инфраструктуры повторяется — иначе при падении Cassandra в DLQ ушли бы все события подряд.

Сообщение в DLQ (JSON): `original_event`, `error_reason`, `error_code`, `failed_at`, `kafka_metadata {topic, partition, offset}`. Отправка в DLQ синхронная (`acks=all`, ждём подтверждения), offset исходного события коммитится только после неё. Посмотреть: `./scripts/dlq.sh`.

## 8. Кластер Cassandra и consistency levels

- Три ноды `cassandra-1..3`, один DC `dc1`, snitch `GossipingPropertyFileSnitch`. Ноды стартуют по очереди (одновременный bootstrap Cassandra не поддерживает).
- Keyspace: `NetworkTopologyStrategy {'dc1': 3}` — каждая строка хранится на всех трёх нодах.
- Запись: **QUORUM** (2 из 3 нод подтвердили).
- Чтение: **QUORUM**. Обоснование: consumer читает состояние, чтобы посчитать новое (read-modify-write). При W=QUORUM и R=QUORUM получается R + W = 2 + 2 > RF = 3: множества нод чтения и записи всегда пересекаются, и чтение видит последнюю запись. С ONE чтение могло бы попасть на ноду, которая только что вернулась и ещё не догнала остальные, и consumer посчитал бы остаток от старого значения — ошибка записалась бы навсегда. ONE быстрее, но для этой задачи цена ошибки выше выигрыша.
- Отказоустойчивость: при остановке одной ноды QUORUM (2 из 3) по-прежнему достижим, consumer работает без ошибок. ALL при этом падает с `Unavailable` — это показывает `./scripts/consistency-demo.sh`.

## 9. Мониторинг

Метрики (`/metrics`):

| Метрика | Тип | Что |
|---|---|---|
| `consumer_lag{topic,partition}` | Gauge | latest offset − committed offset |
| `events_processed_total{event_type,result}` | Counter | обработанные события (`applied`, `duplicate`, `ignored_out_of_order`) |
| `event_processing_duration_seconds` | Histogram | время обработки события |
| `cassandra_write_errors_total` | Counter | ошибки записи в Cassandra |
| `cassandra_read_errors_total`, `events_dlq_total{error_code}`, `consumer_paused` | | дополнительно |

Lag считает отдельный клиент Kafka в фоновом потоке: он не входит в группу, а только читает committed offset группы и конец партиций. Поэтому lag виден, даже когда обработка стоит.

`/health`: 200, если Kafka и Cassandra доступны, иначе 503 (с указанием, что именно упало).

Grafana: дашборд Warehouse Consumer — lag по партициям, throughput, ошибки Cassandra, p50/p95 времени обработки, DLQ.

Алерты Prometheus: `ConsumerLagHigh` (суммарный lag > 50 дольше 30 с), `ConsumerDown` (consumer не отвечает), `CassandraWriteErrors`.

## 10. Schema evolution

- Формат: Avro, Confluent Schema Registry.
- Subject naming: **TopicRecordNameStrategy** (`warehouse-events-com.warehouse.events.ProductReceived`). Восемь типов событий живут в одном топике, у каждого своя версионируемая схема.
- Совместимость: **BACKWARD** (глобально в Schema Registry и для каждого subject). Новая схема должна уметь читать данные, записанные старой. Это позволяет добавлять поля со значением по умолчанию, не ломая старые события в топике.
- V2 `ProductReceived` добавляет `supplier_id: ["null","string"], default null`.
- Consumer читает каждое сообщение по схеме писателя (id схемы лежит в первых 5 байтах сообщения), узнаёт версию схемы через Schema Registry и явно обрабатывает обе версии в `app/schemas.py::upgrade()`: у v1 поля нет, ставится `None`; у v2 берётся значение. `supplier_id` и версия схемы пишутся в `event_history_by_product` (колонка добавлена миграцией V2).

Как добавить новую версию события:
1. Создать файл схемы с новым полем, у которого есть `default` (иначе BACKWARD не пройдёт).
2. Проверить совместимость и зарегистрировать: `docker compose run --rm producer schemas check-v2` (или `POST /compatibility/subjects/<subject>/versions/latest`).
3. Если поле нужно хранить — добавить миграцию `V<n>__....cql` с `ALTER TABLE ... ADD`.
4. Добавить обработку новой версии в `upgrade()`; старые версии продолжают обрабатываться.
5. Сначала выкатить consumer, потом producer, который пишет новой схемой (порядок, который даёт BACKWARD).

## Сценарии защиты

В каждом сценарии producer печатает команды для проверки (`./scripts/cql.sh "..."`). Логи обработки: `docker compose logs -f consumer`.

**1. Базовый цикл.** `docker compose run --rm producer scenario 1`. Ожидаемо на пустой базе: ZONE-A available=25, reserved=30 (после ORDER_CREATED reserved был 45), ZONE-B available=20, total_available=45.

**2. Идемпотентность.** `docker compose run --rm producer scenario 2`. Событие отправляется дважды с одним `event_id`: available=50, в логах второй раз `result=DUPLICATE`.

**3. Консистентность таблиц.** `docker compose run --rm producer scenario 3`, затем три запроса из вывода — во всех трёх таблицах 100.

**4. События вне порядка.** `docker compose run --rm producer scenario 4`. Время событий: сейчас, +5 мин, +2 мин. Третье событие `IGNORED_OUT_OF_ORDER`, остаток 80. Можно вручную: `send ... --ts 12:00`.

**5. DLQ.** `docker compose run --rm producer scenario 5` (PRODUCT_SHIPPED с quantity=-5, затем валидное событие). Consumer не падает, `./scripts/dlq.sh` показывает событие с `VALIDATION_ERROR`, валидное событие обработано. Битые байты: `producer invalid --kind garbage`.

**6. Кластер.**
```bash
docker exec cassandra-1 nodetool status                         # 3 ноды UN
docker compose run --rm producer scenario 6                     # SKU-006 = 200
docker stop cassandra-2
docker compose run --rm producer send PRODUCT_SHIPPED --product SKU-006 --zone ZONE-A --qty 50
./scripts/cql.sh "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-006' AND zone_id='ZONE-A'"   # 150
./scripts/consistency-demo.sh                                   # ONE и QUORUM работают, ALL — Unavailable
docker start cassandra-2
docker exec cassandra-1 nodetool status                         # через ~1 мин снова 3 ноды UN
```

**7. Мониторинг и lag.**
```bash
curl -i localhost:8000/health
curl -s localhost:8000/metrics | grep -E '^(consumer_lag|events_processed_total)'
./scripts/lag-demo.sh                        # пауза обработки + 200 событий: lag растёт
# Grafana: http://localhost:3000 ; алерт ConsumerLagHigh: http://localhost:9090/alerts (~30–60 с)
curl -X POST localhost:8000/admin/resume     # lag уходит в 0
```
Пауза делается через `/admin/pause`: процесс жив и отдаёт метрики, а обработка стоит, поэтому рост lag виден на графике. Если остановить контейнер (`docker stop consumer`), его `/metrics` пропадает вместе с ним — тогда срабатывает алерт `ConsumerDown`, а после `docker start consumer` lag на графике снижается до нуля.

**8. Schema evolution.**
```bash
docker compose run --rm producer schemas register    # v1 всех схем, compatibility BACKWARD
docker compose run --rm producer schemas check-v2    # проверка совместимости и регистрация v2
docker compose run --rm producer scenario 8          # одно событие v1, одно v2
docker compose run --rm producer schemas list        # у ProductReceived версии [1, 2]
```
В `event_history_by_product` для SKU-008: у v1 `supplier_id = null`, у v2 `SUP-001`.

## Тесты

Бизнес-логика проверяется без Kafka и Cassandra: полный сценарий 1, дубликаты, события вне порядка, валидация, ретрай после сбоя записи, чтение v1/v2 схем.

```bash
cd consumer && pip install -r requirements.txt pytest && python -m pytest -q
```

## Компромиссы и ограничения

- Read-modify-write вместо counter: идемпотентно и атомарно в batch, но требует последовательной обработки товара одним consumer (обеспечено ключом партиции).
- Timestamp-подход к порядку теряет запоздавшие дельта-события (так задано условием).
- События заказов в отдельных партициях: при нескольких экземплярах consumer нужна LWT-блокировка.
- `processed_events` с TTL 7 дней: очень поздние дубли не распознаются.
- Повторная отправка события из DLQ с тем же `event_id` будет пропущена как дубликат (отметка `DLQ` в `processed_events`): для повтора нужен новый `event_id` или удаление отметки.
- Один брокер Kafka (RF=1 для топиков) — упрощение для стенда; в продакшене 3 брокера, RF=3, `min.insync.replicas=2`.
