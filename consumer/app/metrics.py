from prometheus_client import Counter, Gauge, Histogram

CONSUMER_LAG = Gauge(
    "consumer_lag", "Отставание consumer group от конца партиции (latest offset - committed offset)",
    ["topic", "partition"])
EVENTS_PROCESSED = Counter(
    "events_processed_total", "Обработанные события (включая дубликаты и проигнорированные)",
    ["event_type", "result"])
EVENTS_DLQ = Counter("events_dlq_total", "События, отправленные в DLQ", ["error_code"])
PROCESSING_DURATION = Histogram(
    "event_processing_duration_seconds", "Время обработки одного события",
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10))
CASSANDRA_WRITE_ERRORS = Counter("cassandra_write_errors_total", "Ошибки записи в Cassandra")
CASSANDRA_READ_ERRORS = Counter("cassandra_read_errors_total", "Ошибки чтения из Cassandra")
CONSUMER_PAUSED = Gauge("consumer_paused", "1 если обработка поставлена на паузу через /admin/pause")
