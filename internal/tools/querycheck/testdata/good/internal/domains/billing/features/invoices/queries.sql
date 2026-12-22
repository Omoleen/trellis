-- name: CreateInvoice :one
INSERT INTO billing.invoices (tenant_id, id) VALUES ($1, $2) RETURNING *;

-- name: InvoiceTotal :one
SELECT sum(l.cents) FROM billing.invoice_lines l JOIN billing.invoices i ON i.id = l.invoice_id WHERE i.id = sqlc.arg(id);

-- name: RepriceLines :exec
WITH changed AS (SELECT invoice_id FROM billing.invoice_lines WHERE cents < 0)
UPDATE billing.invoice_lines SET cents = 0 WHERE invoice_id IN (SELECT invoice_id FROM changed);
