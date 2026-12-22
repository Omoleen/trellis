-- name: CreateOrder :one
INSERT INTO orders.orders (tenant_id, id, customer_id, status, total_cents)
VALUES ($1, $2, $3, 'placed', $4)
RETURNING *;

-- name: CreateOrderLines :exec
INSERT INTO orders.order_lines (tenant_id, order_id, line, sku, quantity, unit_cents)
SELECT sqlc.arg(tenant_id)::uuid, sqlc.arg(order_id)::uuid,
       unnest(sqlc.arg(lines)::int[]), unnest(sqlc.arg(skus)::text[]),
       unnest(sqlc.arg(quantities)::int[]), unnest(sqlc.arg(unit_cents)::bigint[]);

-- name: GetOrder :one
SELECT * FROM orders.orders WHERE id = $1;

-- name: OrderLines :many
SELECT * FROM orders.order_lines WHERE order_id = $1 ORDER BY line;

-- name: MarkInvoiced :one
-- Only a placed order becomes invoiced; a redelivered event finds no row.
UPDATE orders.orders SET status = 'invoiced', invoice_id = $2, version = version + 1
WHERE id = $1 AND status = 'placed'
RETURNING *;
