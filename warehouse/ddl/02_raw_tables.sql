-- RAW LAYER: every table keeps the source's own fields untouched (text or the original JSON),
-- plus ingestion metadata. Rows are only ever appended, so history is preserved.

-- Sales API: one row per order document, stored as the original JSON.
CREATE TABLE IF NOT EXISTS raw.sales_orders (
    raw_id            BIGSERIAL PRIMARY KEY,
    order_id          TEXT,
    source_updated_at TEXT,
    payload           JSONB NOT NULL,
    _api_page         INT,
    _batch_id         TEXT NOT NULL,
    _source           TEXT NOT NULL DEFAULT 'sales_api',
    _ingested_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_raw_sales_orders_order ON raw.sales_orders (order_id, _ingested_at);

-- WMS inventory snapshots (CSV). All columns kept as text: formats differ by warehouse.
CREATE TABLE IF NOT EXISTS raw.inventory_snapshots (
    raw_id         BIGSERIAL PRIMARY KEY,
    snapshot_date  TEXT,
    warehouse_code TEXT,
    sku            TEXT,
    qty_on_hand    TEXT,
    qty_reserved   TEXT,
    reorder_point  TEXT,
    unit_cost      TEXT,
    _source_file   TEXT NOT NULL,
    _row_number    INT NOT NULL,
    _batch_id      TEXT NOT NULL,
    _source        TEXT NOT NULL DEFAULT 'wms_csv',
    _ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ERP purchase orders (Excel workbooks, one per month).
CREATE TABLE IF NOT EXISTS raw.purchase_orders (
    raw_id        BIGSERIAL PRIMARY KEY,
    po_number     TEXT,
    supplier_id   TEXT,
    item_code     TEXT,
    order_date    TEXT,
    expected_date TEXT,
    received_date TEXT,
    qty_ordered   TEXT,
    qty_received  TEXT,
    unit_cost     TEXT,
    currency      TEXT,
    status        TEXT,
    last_modified TEXT,
    _source_file  TEXT NOT NULL,
    _sheet        TEXT NOT NULL,
    _row_number   INT NOT NULL,
    _batch_id     TEXT NOT NULL,
    _source       TEXT NOT NULL DEFAULT 'erp_excel',
    _ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ERP supplier master (Excel).
CREATE TABLE IF NOT EXISTS raw.suppliers (
    raw_id          BIGSERIAL PRIMARY KEY,
    supplier_id     TEXT,
    supplier_name   TEXT,
    country         TEXT,
    lead_time_days  TEXT,
    payment_terms   TEXT,
    rating          TEXT,
    _source_file    TEXT NOT NULL,
    _row_number     INT NOT NULL,
    _batch_id       TEXT NOT NULL,
    _source         TEXT NOT NULL DEFAULT 'erp_excel',
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- CRM customers (extracted from the CRM database by updated_at).
CREATE TABLE IF NOT EXISTS raw.crm_customers (
    raw_id        BIGSERIAL PRIMARY KEY,
    customer_id   TEXT,
    first_name    TEXT,
    last_name     TEXT,
    email         TEXT,
    phone         TEXT,
    city          TEXT,
    state         TEXT,
    region        TEXT,
    segment       TEXT,
    created_at    TEXT,
    updated_at    TEXT,
    _batch_id     TEXT NOT NULL,
    _source       TEXT NOT NULL DEFAULT 'crm_db',
    _ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Carrier shipment files (JSON): one row per shipment, original JSON kept.
CREATE TABLE IF NOT EXISTS raw.shipments (
    raw_id          BIGSERIAL PRIMARY KEY,
    tracking_number TEXT,
    carrier         TEXT,
    payload         JSONB NOT NULL,
    _source_file    TEXT NOT NULL,
    _batch_id       TEXT NOT NULL,
    _source         TEXT NOT NULL DEFAULT 'logistics_json',
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Product master (CSV) and price change files (Excel).
CREATE TABLE IF NOT EXISTS raw.product_catalog (
    raw_id        BIGSERIAL PRIMARY KEY,
    product_id    TEXT,
    sku           TEXT,
    product_name  TEXT,
    category      TEXT,
    subcategory   TEXT,
    brand         TEXT,
    supplier_id   TEXT,
    unit_cost     TEXT,
    list_price    TEXT,
    currency      TEXT,
    updated_at    TEXT,
    _source_file  TEXT NOT NULL,
    _row_number   INT NOT NULL,
    _batch_id     TEXT NOT NULL,
    _source       TEXT NOT NULL DEFAULT 'product_files',
    _ingested_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.product_price_updates (
    raw_id          BIGSERIAL PRIMARY KEY,
    sku             TEXT,
    new_list_price  TEXT,
    new_unit_cost   TEXT,
    effective_date  TEXT,
    reason          TEXT,
    _source_file    TEXT NOT NULL,
    _row_number     INT NOT NULL,
    _batch_id       TEXT NOT NULL,
    _source         TEXT NOT NULL DEFAULT 'product_files',
    _ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
