"""Consumer Service: Kafka warehouse-events -> Cassandra.

Семантика at-least-once:
  poll -> обработать -> записать в Cassandra (или в DLQ) -> commit offset (синхронно).
Автокоммит выключен. Если сервис упадёт между записью и коммитом, событие придёт снова,
и его отсечёт проверка event_id в processed_events (идемпотентность).
"""
import json
import logging
import signal
import sys
import threading
import time

from cassandra import OperationTimedOut, ReadFailure, ReadTimeout, Unavailable, WriteFailure, WriteTimeout
from cassandra.cluster import NoHostAvailable
from confluent_kafka import Consumer, KafkaError, KafkaException

from . import cassandra_repo, config, http_server, metrics, migrations
from .dlq import DlqError, DlqPublisher
from .lag import LagMonitor
from .model import SENT_TO_DLQ, KafkaMeta, ProcessedMark
from .processor import Processor
from .schemas import EventDecoder
from .validation import ProcessingError

# Временные ошибки инфраструктуры: событие НЕ в DLQ, а повтор с backoff без коммита offset.
TRANSIENT_ERRORS = (NoHostAvailable, Unavailable, WriteTimeout, ReadTimeout, WriteFailure,
                    ReadFailure, OperationTimedOut, DlqError)


class JsonFormatter(logging.Formatter):
    FIELDS = ("event_id", "event_type", "partition", "offset", "result", "schema",
              "error_code", "attempt", "duration_ms")

    def format(self, record):
        data = {"ts": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"), "level": record.levelname,
                "logger": record.name, "msg": record.getMessage()}
        for f in self.FIELDS:
            if hasattr(record, f):
                data[f] = getattr(record, f)
        if record.exc_info:
            data["exc"] = self.formatException(record.exc_info)
        return json.dumps(data, ensure_ascii=False, default=str)


def setup_logging():
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler])
    logging.getLogger("cassandra").setLevel(logging.WARNING)


log = logging.getLogger("consumer")


class App:
    def __init__(self):
        self.stop = threading.Event()
        self.state = http_server.State()
        self.paused = False

    # ------------------------------------------------------------- startup
    def start(self):
        http_server.start(config.HTTP_PORT, self.state)  # /health сразу отвечает 503, пока не готово

        self.cluster, session = cassandra_repo.connect()
        migrations.run(session, config.CASSANDRA_KEYSPACE, config.CASSANDRA_LOCAL_DC,
                       config.CASSANDRA_REPLICATION_FACTOR)
        self.repo = cassandra_repo.CassandraRepository(session)
        self.processor = Processor(self.repo)
        self.decoder = EventDecoder(config.SCHEMA_REGISTRY_URL, config.KAFKA_TOPIC)
        self.dlq = DlqPublisher()

        self.lag = LagMonitor(self.stop)
        self.lag.start()
        self.state.kafka_ok = lambda: self.lag.kafka_ok
        self.state.cassandra_ok = self.repo.ping

        self.consumer = Consumer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.KAFKA_GROUP_ID,
            "enable.auto.commit": False,         # коммитим сами, после обработки
            "auto.offset.reset": "earliest",     # новая группа читает топик с начала
            "partition.assignment.strategy": "cooperative-sticky",
        })
        self.consumer.subscribe([config.KAFKA_TOPIC], on_assign=self._on_assign,
                                on_revoke=self._on_revoke)
        log.info("consumer started", extra={"result": config.KAFKA_GROUP_ID})

    def _on_assign(self, consumer, partitions):
        log.info("partitions assigned: %s", [p.partition for p in partitions])
        if self.paused:
            consumer.pause(partitions)

    def _on_revoke(self, consumer, partitions):
        log.info("partitions revoked: %s", [p.partition for p in partitions])

    # ---------------------------------------------------------------- loop
    def run(self):
        while not self.stop.is_set():
            self._apply_pause()
            msg = self.consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("kafka error: %s", msg.error())
                continue
            if self.handle(msg):
                # синхронный коммит: offset следующего сообщения = текущий + 1
                try:
                    self.consumer.commit(message=msg, asynchronous=False)
                except KafkaException as exc:
                    # например, ребаланс: событие придёт повторно и будет отсечено как дубликат
                    log.warning("offset commit failed: %s", exc,
                                extra={"partition": msg.partition(), "offset": msg.offset()})

    def _apply_pause(self):
        want = self.state.pause_requested.is_set()
        if want != self.paused:
            assignment = self.consumer.assignment()
            (self.consumer.pause if want else self.consumer.resume)(assignment)
            self.paused = want
            metrics.CONSUMER_PAUSED.set(1 if want else 0)
            log.warning("processing %s", "PAUSED" if want else "RESUMED")

    def handle(self, msg) -> bool:
        """True -> можно коммитить offset. False -> остановка во время ретраев, не коммитим."""
        meta = KafkaMeta(msg.partition(), msg.offset())
        ctx = {"partition": meta.partition, "offset": meta.offset}
        started = time.monotonic()

        try:
            event, record_name, version = self.decoder.decode(msg.value())
        except Exception as exc:
            return self._to_dlq(msg, meta, {"raw_value_base64": msg.value()}, "DESERIALIZATION_ERROR",
                                str(exc), ctx)

        ctx.update(event_id=event.get("event_id"), event_type=event.get("event_type"),
                   schema=f"{record_name.rsplit('.', 1)[-1]} v{version}")
        attempt = 0
        while True:
            attempt += 1
            try:
                result = self.processor.process(event, meta, version)
                duration = time.monotonic() - started
                metrics.PROCESSING_DURATION.observe(duration)
                metrics.EVENTS_PROCESSED.labels(event["event_type"], result.lower()).inc()
                log.info("event processed", extra={**ctx, "result": result,
                                                   "duration_ms": round(duration * 1000, 1)})
                return True
            except ProcessingError as exc:
                return self._to_dlq(msg, meta, event, exc.code, exc.message, ctx)
            except TRANSIENT_ERRORS as exc:
                backoff = min(2 ** (attempt - 1) * 0.5, config.RETRY_MAX_BACKOFF_SECONDS)
                log.warning("transient error, retry in %.1fs: %s", backoff, exc,
                            extra={**ctx, "attempt": attempt})
                if self.stop.wait(backoff):
                    return False
            except Exception as exc:  # неожиданная ошибка не должна останавливать consumer
                log.exception("unexpected processing error", extra=ctx)
                return self._to_dlq(msg, meta, event, "PROCESSING_ERROR", repr(exc), ctx)

    def _to_dlq(self, msg, meta, original, code, reason, ctx) -> bool:
        attempt = 0
        while True:
            attempt += 1
            try:
                self.dlq.send(original_event=original, error_code=code, error_reason=reason,
                              partition=meta.partition, offset=meta.offset, key=msg.key())
                break
            except DlqError as exc:
                log.warning("DLQ unavailable, retry: %s", exc, extra={**ctx, "attempt": attempt})
                if self.stop.wait(min(attempt, 10)):
                    return False
        metrics.EVENTS_DLQ.labels(code).inc()
        log.warning("event sent to DLQ: %s", reason, extra={**ctx, "result": SENT_TO_DLQ, "error_code": code})
        if isinstance(original, dict) and original.get("event_id"):
            try:
                self.repo.mark(ProcessedMark(original["event_id"], str(original.get("event_type")),
                                             SENT_TO_DLQ, meta))
            except Exception as exc:  # отметка нужна только для аудита
                log.warning("cannot mark DLQ event: %s", exc, extra=ctx)
        return True

    # ------------------------------------------------------------ shutdown
    def shutdown(self, *_):
        log.info("shutdown requested")
        self.stop.set()

    def close(self):
        try:
            self.consumer.close()  # выходим из группы, ребаланс сразу
        finally:
            self.dlq.close()
            self.cluster.shutdown()


def main():
    setup_logging()
    app = App()
    signal.signal(signal.SIGTERM, app.shutdown)
    signal.signal(signal.SIGINT, app.shutdown)
    app.start()
    try:
        app.run()
    finally:
        app.close()


if __name__ == "__main__":
    main()
