-- name: PlansWithInvoices :many
SELECT * FROM billing.plans p JOIN billing.invoices i ON i.id = p.id;
