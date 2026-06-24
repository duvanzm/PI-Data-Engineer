CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS raw.ecommerce_data_rows (
    id BIGSERIAL PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_sheet TEXT NOT NULL DEFAULT '',
    row_number BIGINT,
    payload JSONB NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_ecommerce_data_rows_source_row
ON raw.ecommerce_data_rows (source_dataset, source_file, source_sheet, row_number);

CREATE TABLE IF NOT EXISTS raw.online_retail_rows (
    id BIGSERIAL PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_sheet TEXT NOT NULL DEFAULT '',
    row_number BIGINT,
    payload JSONB NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS ux_online_retail_rows_source_row
ON raw.online_retail_rows (source_dataset, source_file, source_sheet, row_number);

CREATE TABLE IF NOT EXISTS staging.ecommerce_transactions_clean (
    raw_id BIGINT PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_sheet TEXT NOT NULL DEFAULT '',
    source_row_number BIGINT,
    invoice_no TEXT,
    stock_code TEXT,
    description TEXT,
    quantity INTEGER,
    invoice_date TIMESTAMP,
    unit_price NUMERIC(14, 4),
    customer_id BIGINT,
    country TEXT,
    is_cancelled BOOLEAN NOT NULL DEFAULT FALSE,
    line_total NUMERIC(16, 4),
    data_quality_flags JSONB NOT NULL DEFAULT '[]'::jsonb,
    transformed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS staging.online_retail_transactions_clean (
    raw_id BIGINT PRIMARY KEY,
    source_dataset TEXT NOT NULL,
    source_file TEXT NOT NULL,
    source_sheet TEXT NOT NULL DEFAULT '',
    source_row_number BIGINT,
    invoice_no TEXT,
    stock_code TEXT,
    description TEXT,
    quantity INTEGER,
    invoice_date TIMESTAMP,
    unit_price NUMERIC(14, 4),
    customer_id BIGINT,
    country TEXT,
    is_cancelled BOOLEAN NOT NULL DEFAULT FALSE,
    line_total NUMERIC(16, 4),
    data_quality_flags JSONB NOT NULL DEFAULT '[]'::jsonb,
    transformed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS mart.dim_product (
    product_key BIGSERIAL PRIMARY KEY,
    product_code TEXT UNIQUE NOT NULL,
    product_name TEXT NOT NULL,
    category TEXT NOT NULL,
    supplier_origin_country TEXT NOT NULL,
    status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.dim_customer (
    customer_key BIGSERIAL PRIMARY KEY,
    customer_id BIGINT UNIQUE NOT NULL,
    customer_label TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.dim_country (
    country_key BIGSERIAL PRIMARY KEY,
    country_name TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.dim_date (
    date_key INTEGER PRIMARY KEY,
    full_date DATE UNIQUE NOT NULL,
    year INTEGER NOT NULL,
    month INTEGER NOT NULL,
    day INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS mart.fact_transactions (
    transaction_key BIGSERIAL PRIMARY KEY,
    source_name TEXT NOT NULL,
    raw_id BIGINT NOT NULL,
    invoice_no TEXT,
    product_key BIGINT REFERENCES mart.dim_product(product_key),
    customer_key BIGINT REFERENCES mart.dim_customer(customer_key),
    country_key BIGINT REFERENCES mart.dim_country(country_key),
    date_key INTEGER REFERENCES mart.dim_date(date_key),
    quantity INTEGER NOT NULL,
    unit_price NUMERIC(14, 4) NOT NULL,
    gross_revenue NUMERIC(16, 4) NOT NULL,
    transaction_type TEXT NOT NULL,
    is_return_or_adjustment BOOLEAN NOT NULL,
    data_quality_flags JSONB NOT NULL,
    UNIQUE (source_name, raw_id)
);

CREATE TABLE IF NOT EXISTS mart.fact_product_daily (
    product_key BIGINT REFERENCES mart.dim_product(product_key),
    date_key INTEGER REFERENCES mart.dim_date(date_key),
    gross_sales_revenue NUMERIC(16, 4) NOT NULL,
    return_revenue NUMERIC(16, 4) NOT NULL,
    net_revenue NUMERIC(16, 4) NOT NULL,
    sales_quantity INTEGER NOT NULL,
    return_quantity INTEGER NOT NULL,
    PRIMARY KEY (product_key, date_key)
);

CREATE TABLE IF NOT EXISTS mart.rejected_transactions (
    source_name TEXT NOT NULL,
    raw_id BIGINT NOT NULL,
    invoice_no TEXT,
    product_code TEXT,
    rejection_reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_name, raw_id, rejection_reason)
);
