#!/usr/bin/env sh
# Выполнить CQL-запрос в keyspace warehouse: ./scripts/cql.sh "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"
# Нода по умолчанию cassandra-1, можно сменить: NODE=cassandra-3 ./scripts/cql.sh "..."
NODE="${NODE:-cassandra-1}"
docker exec "$NODE" cqlsh -k warehouse -e "CONSISTENCY ${CL:-QUORUM}; $1"
