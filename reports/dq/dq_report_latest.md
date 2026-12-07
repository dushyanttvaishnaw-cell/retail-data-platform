# Data Quality Report

Run `retail_warehouse_load__manual__2026-12-07T01:20:24+00:00` at 2026-12-07T01:21:04+00:00  

**17 of 23 checks passed.** Error-level failures: 0. Warnings: 6.

| Check | Layer | Severity | Status | Failing rows | Description |
|---|---|---|---|---|---|
| ingestion_failed_tasks_last_run | ingestion | error | PASS | 0 | Ingestion tasks that failed in the latest ingestion run |
| raw_records_missing_primary_key | raw | warn | WARN | 25 | Source records without a primary key (quarantined at ingestion, never loaded to raw) |
| raw_duplicate_api_documents | raw | warn | WARN | 300 | Identical order documents delivered more than once by the API (deduplicated in staging) |
| fact_sales_duplicate_order_lines | marts | error | PASS | 0 | Order lines present more than once in fact_sales |
| fact_shipments_duplicate_tracking | marts | error | PASS | 0 | Tracking numbers present more than once in fact_shipments |
| fact_po_duplicate_po_numbers | marts | error | PASS | 0 | Purchase orders present more than once |
| null_primary_keys | marts | error | PASS | 0 | Null surrogate keys in any fact or dimension |
| orphan_fact_sales_dimension_keys | marts | error | PASS | 0 | fact_sales rows whose customer, product or date key has no dimension row |
| orphan_shipments_without_order | transform | warn | WARN | 50 | Shipments referencing an order the sales API has not delivered (quarantined; resolves if the order arrives late) |
| unresolved_customers_share_pct | transform | warn | PASS | 2 | Percent of order lines that could not be matched to a CRM customer (guest checkouts) |
| invalid_product_ids | marts | error | PASS | 0 | SKUs not in the standard XX-00000 format |
| invalid_customer_ids | marts | error | PASS | 0 | Customer ids not in the CRM format |
| negative_inventory_in_fact | marts | error | PASS | 0 | Negative stock quantities that reached the fact table |
| negative_inventory_rejected | transform | warn | WARN | 180 | Negative stock rows received from warehouses (quarantined) |
| invalid_dates_in_facts | marts | error | PASS | 0 | Future, too-old or out-of-order dates in fact tables |
| future_dated_orders_rejected | transform | warn | WARN | 30 | Orders with an impossible future order date (quarantined) |
| sales_line_reconciliation | marts | error | PASS | 0 | Staged order lines minus (loaded + quarantined) lines; must be 0 |
| sales_amount_reconciliation_cents | marts | error | PASS | 0 | Difference in cents between source and fact gross sales (local currency) |
| po_reconciliation | marts | error | PASS | 0 | Staged POs minus (loaded + quarantined) POs; must be 0 |
| missing_shipments_for_shipped_orders | marts | warn | WARN | 175 | Shipped orders older than 14 days with no carrier shipment record |
| scd2_customers_not_one_current_version | marts | error | PASS | 0 | Customers without exactly one current SCD2 version |
| scd2_products_not_one_current_version | marts | error | PASS | 0 | Products without exactly one current SCD2 version |
| rejected_record_rate_pct_x100 | transform | warn | PASS | 129 | Rejected records as percent x100 of all raw records (warn above 2.00%) |

## Quarantined records

| Layer | Source | Reason | Records |
|---|---|---|---|
| transform | inventory | duplicate row in export | 200 |
| transform | inventory | negative quantity on hand | 180 |
| transform | sales_api | order date in the future | 77 |
| transform | sales_api | unknown sku | 60 |
| transform | inventory | missing sku | 60 |
| transform | logistics | order does not exist | 50 |
| transform | sales_api | non-positive quantity | 40 |
| transform | logistics | delivered before shipped | 30 |
| ingestion | sales_api | missing order_id (primary key) | 25 |
| transform | erp | unknown item code | 15 |
