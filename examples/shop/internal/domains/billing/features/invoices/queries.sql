-- name: CreateInvoice :one
-- One invoice per order is the constraint's job (D15): a duplicate returns
-- no row instead of a read before every insert.
INSERT INTO billing.invoices (tenant_id, id, order_id, status, total_cents, currency)
VALUES ($1, $2, $3, 'open', $4, $5)
ON CONFLICT (tenant_id, order_id) DO NOTHING
RETURNING *;

-- name: CreateInvoiceLines :exec
INSERT INTO billing.invoice_lines (tenant_id, invoice_id, line, sku, quantity, unit_cents)
SELECT sqlc.arg(tenant_id)::uuid, sqlc.arg(invoice_id)::uuid,
       unnest(sqlc.arg(lines)::int[]), unnest(sqlc.arg(skus)::text[]),
       unnest(sqlc.arg(quantities)::int[]), unnest(sqlc.arg(unit_cents)::bigint[]);

-- name: GetInvoice :one
SELECT * FROM billing.invoices WHERE id = $1;

-- name: GetInvoiceByOrder :one
SELECT * FROM billing.invoices WHERE order_id = $1;

-- name: GetInvoiceForUpdate :one
SELECT * FROM billing.invoices WHERE id = $1 FOR UPDATE;

-- name: InvoiceLines :many
SELECT * FROM billing.invoice_lines WHERE invoice_id = $1 ORDER BY line;

-- name: InvoiceStatus :one
SELECT status FROM billing.invoices WHERE id = $1;

-- name: VoidInvoice :one
-- A conditional update (D6): no row back means another writer won.
UPDATE billing.invoices SET status = 'void', version = version + 1
WHERE id = $1 AND version = $2
RETURNING *;
