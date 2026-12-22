# Design: billing / 001-create-invoice

## Inputs (GE1–GE3)
- Requirements: BILL-12

## Traceability (GD11)
| Requirement / problem / target | Operation or component | Test (tier) |
|---|---|---|
| BILL-12 tenants are isolated | CreateInvoice | TestCreateInvoice_OtherTenantCannotRead (integration) |
| BILL-12 retries are safe | CreateInvoice | TestCreateInvoice_Idempotent (integration) |
