# Power BI version (optional)

The live dashboard for this project is the HTML page in `dashboards/site/` (published with GitHub Pages),
because it needs no installed software. This folder holds what is needed to build the same five pages in
Power BI Desktop on top of the warehouse. A `.pbix` file is not committed: it can only be created in
Power BI Desktop (Windows), and this repository does not claim one exists.

## Connect

1. Run the pipeline so PostgreSQL has data (`docker compose up`, or `scripts/full_demo.sh`).
2. Power BI Desktop > Get Data > PostgreSQL database: server `localhost:5432`, database `retail_dw`,
   user `retail` (password from `.env`). Import mode.
3. Select the star schema tables from schema `marts`:
   `fact_sales`, `fact_inventory`, `fact_purchase_orders`, `fact_shipments`,
   `dim_customer`, `dim_product`, `dim_supplier`, `dim_warehouse`, `dim_date`,
   plus `reporting.rpt_pipeline_runs`, `reporting.rpt_dq_latest` and `quarantine.quarantine_summary`
   for the monitoring page.

## Model

Relationships (single direction, many-to-one, from fact to dimension):

| From | To |
|---|---|
| fact_sales[order_date_key] | dim_date[date_key] |
| fact_sales[customer_key] | dim_customer[customer_key] |
| fact_sales[product_key] | dim_product[product_key] |
| fact_sales[warehouse_key] | dim_warehouse[warehouse_key] |
| fact_inventory[snapshot_date_key] | dim_date[date_key] (inactive; use USERELATIONSHIP or a role-playing copy) |
| fact_inventory[product_key] | dim_product[product_key] |
| fact_inventory[warehouse_key] | dim_warehouse[warehouse_key] |
| fact_purchase_orders[order_date_key] | dim_date[date_key] (inactive) |
| fact_purchase_orders[supplier_key] | dim_supplier[supplier_key] |
| fact_purchase_orders[product_key] | dim_product[product_key] |
| fact_shipments[shipped_date_key] | dim_date[date_key] (inactive) |
| fact_shipments[customer_key] | dim_customer[customer_key] |
| fact_shipments[warehouse_key] | dim_warehouse[warehouse_key] |

Mark `dim_date` as the date table (column `full_date`). Because `dim_customer` and `dim_product` are SCD
Type 2, slicing by customer region or product price shows history as it was at the time of each sale.

Measures are in `measures.dax`; the colour theme is `theme.json` (same palette as the HTML dashboard).

## Pages

Same as the HTML dashboard: Executive, Sales, Inventory, Supply Chain, Pipeline Monitoring.
