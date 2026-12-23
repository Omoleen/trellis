-- name: ListInvoices :many
-- Keyset pagination (§4.4): newest first, after the cursor when one is
-- given. Page first, then count each returned invoice's lines: grouping
-- before the LIMIT would aggregate every invoice of the tenant for each
-- page. The cursor is one range (no "IS NULL OR"), so the index on
-- (tenant_id, created_at DESC, id DESC) serves the first page and the rest.
SELECT i.id, i.order_id, i.status, i.total_cents, i.currency, i.created_at,
       (SELECT count(*) FROM billing.invoice_lines l
        WHERE l.tenant_id = i.tenant_id AND l.invoice_id = i.id)::int AS line_count
FROM billing.invoices i
WHERE (i.created_at, i.id) < (coalesce(sqlc.narg(after_created)::timestamptz, 'infinity'),
                              coalesce(sqlc.narg(after_id)::uuid, 'ffffffff-ffff-ffff-ffff-ffffffffffff'))
ORDER BY i.created_at DESC, i.id DESC
LIMIT sqlc.arg(row_limit)::bigint;
