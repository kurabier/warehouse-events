#!/usr/bin/env sh
# Показать содержимое DLQ-топика (с начала, выходит через 5 секунд без новых сообщений)
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic warehouse-events-dlq --from-beginning --timeout-ms 5000 \
  --property print.key=true --property print.partition=true --property print.offset=true
