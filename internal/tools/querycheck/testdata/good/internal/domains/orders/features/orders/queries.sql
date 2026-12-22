-- name: Orders :many
SELECT * FROM orders.orders WHERE tenant_id = $1;
