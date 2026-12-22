package invoices

import (
	_ "example.com/shop/internal/domains/billing/features/overview/db"
	_ "example.com/shop/internal/domains/billing/transport/httpapi"
	_ "example.com/shop/internal/domains/orders/features/orders"
)
