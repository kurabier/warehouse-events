#!/usr/bin/env sh
# Сценарий 6, шаг 10: разница CL=ONE / QUORUM / ALL. Запускать, когда одна нода остановлена:
#   docker stop cassandra-2 && ./scripts/consistency-demo.sh
Q="SELECT product_id, total_available FROM inventory_by_product WHERE product_id='SKU-006';"
for CL in ONE QUORUM ALL; do
  echo "=== CONSISTENCY $CL (чтение) ==="
  docker exec cassandra-1 cqlsh -k warehouse -e "CONSISTENCY $CL; $Q" 2>&1 | tail -n 4
done
echo "=== CONSISTENCY ALL (запись) ==="
docker exec cassandra-1 cqlsh -k warehouse -e "CONSISTENCY ALL; UPDATE inventory_by_product SET updated_at = toTimestamp(now()) WHERE product_id='CL-DEMO';" 2>&1 | tail -n 2
echo "Ожидаемо при 2 живых нодах из 3 (RF=3): ONE и QUORUM работают, ALL -> Unavailable"
