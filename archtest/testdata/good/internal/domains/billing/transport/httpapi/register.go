package httpapi

import (
	_ "example.com/shop/internal/domains/billing"
	_ "example.com/shop/internal/domains/billing/features/invoices"
	_ "example.com/shop/internal/domains/billing/transport"
)
