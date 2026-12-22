package module

import (
	_ "example.com/shop/internal/domains/billing/clients"
	_ "example.com/shop/internal/domains/billing/features/invoices"
	_ "example.com/shop/internal/domains/billing/transport"
	_ "example.com/shop/internal/domains/billing/transport/httpapi"
)
