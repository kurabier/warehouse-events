"""Фоновый расчёт consumer lag.

Используется отдельный клиент Kafka с тем же group.id, но без subscribe(): он не входит
в группу и не мешает основному consumer, а только читает committed offset группы и
high watermark партиций. Поэтому lag продолжает считаться, даже когда обработка на паузе.
"""
import logging
import threading

from confluent_kafka import Consumer, TopicPartition

from . import config, metrics

log = logging.getLogger(__name__)


class LagMonitor(threading.Thread):
    def __init__(self, stop: threading.Event):
        super().__init__(name="lag-monitor", daemon=True)
        self.stop = stop
        self.kafka_ok = False
        self.client = Consumer({
            "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
            "group.id": config.KAFKA_GROUP_ID,
            "enable.auto.commit": False,
        })

    def run(self):
        while not self.stop.is_set():
            try:
                self.refresh()
                self.kafka_ok = True
            except Exception as exc:
                self.kafka_ok = False
                log.warning("lag refresh failed: %s", exc)
            self.stop.wait(config.LAG_REFRESH_SECONDS)
        self.client.close()

    def refresh(self):
        topic = config.KAFKA_TOPIC
        md = self.client.list_topics(topic, timeout=5)
        if md.topics[topic].error is not None:
            raise RuntimeError(str(md.topics[topic].error))
        partitions = [TopicPartition(topic, p) for p in md.topics[topic].partitions]
        committed = self.client.committed(partitions, timeout=5)
        for tp in committed:
            low, high = self.client.get_watermark_offsets(TopicPartition(topic, tp.partition), timeout=5)
            # offset < 0: группа ещё ничего не коммитила -> отставание от начала партиции
            position = tp.offset if tp.offset >= 0 else low
            metrics.CONSUMER_LAG.labels(topic, str(tp.partition)).set(max(high - position, 0))
