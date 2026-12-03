#!/usr/bin/env sh
# Сценарий 7: lag растёт, пока обработка на паузе, и уходит после resume.
set -e
curl -s -X POST localhost:8000/admin/pause; echo
docker compose run --rm producer generate --count 200 --rate 50
sleep 6; echo "lag сейчас:"; curl -s localhost:8000/metrics | grep '^consumer_lag'
echo "Подождите ~1 минуту: алерт ConsumerLagHigh станет firing на http://localhost:9090/alerts"
echo "Затем: curl -X POST localhost:8000/admin/resume"
