-- Schema evolution: ProductReceived v2 добавляет supplier_id.
-- Для событий v1 колонка остаётся null.
ALTER TABLE event_history_by_product ADD supplier_id text;
