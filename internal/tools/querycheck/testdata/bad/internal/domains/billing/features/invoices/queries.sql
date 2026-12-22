-- name: TouchPlans :exec
UPDATE billing.plans SET id = id;

-- name: ReadOrders :many
SELECT * FROM orders.orders;

-- name: ReadSecrets :many
-- cross-domain: we really want these
SELECT * FROM orders.secrets;
