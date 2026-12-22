-- name: InvoicesWithPlans :many
SELECT i.id, p.name FROM billing.invoices i JOIN billing.plans p ON p.id = i.plan_id;

-- name: InvoicesWithOrders :many
-- cross-domain: the overview shows which order each invoice belongs to
SELECT i.id, o.id FROM billing.invoices i JOIN orders.orders o ON o.invoice_id = i.id;
