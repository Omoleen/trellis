-- name: ListInvoices :many
-- Keyset pagination (§4.4): newest first, after the cursor when one is given.
SELECT i.id, i.order_id, i.status, i.total_cents, i.currency, i.created_at,
       count(l.line)::int AS line_count
FROM billing.invoices i
LEFT JOIN billing.invoice_lines l ON l.invoice_id = i.id
WHERE sqlc.narg(after_created)::timestamptz IS NULL
   OR (i.created_at, i.id) < (sqlc.narg(after_created)::timestamptz, sqlc.narg(after_id)::uuid)
GROUP BY i.tenant_id, i.id  -- the primary key: the other columns depend on it
ORDER BY i.created_at DESC, i.id DESC
LIMIT sqlc.arg(row_limit)::bigint;
