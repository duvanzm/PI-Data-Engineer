import os

from airflow.providers.postgres.hooks.postgres import PostgresHook


CONN_ID = os.getenv("RAW_DB_CONN_ID", "warehouse_postgres")
RAW_SCHEMA = "raw"
STAGING_SCHEMA = "staging"

SOURCE_CONFIGS = [
    {
        "raw_table": "ecommerce_data_rows",
        "staging_table": "ecommerce_transactions_clean",
        "invoice_key": "InvoiceNo",
        "unit_price_key": "UnitPrice",
        "customer_id_key": "CustomerID",
    },
    {
        "raw_table": "online_retail_rows",
        "staging_table": "online_retail_transactions_clean",
        "invoice_key": "Invoice",
        "unit_price_key": "Price",
        "customer_id_key": "Customer ID",
    },
]


def transform_raw_to_staging():
    """Limpia y tipa cada fuente RAW en su propia tabla staging."""

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    with hook.get_conn() as conn:
        for config in SOURCE_CONFIGS:
            _create_staging_table(conn, config["staging_table"])
            _merge_clean_transactions(conn, config)


def _create_staging_table(conn, table_name: str):
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {STAGING_SCHEMA};")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {STAGING_SCHEMA}.{table_name} (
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
            """
        )
    conn.commit()


def _merge_clean_transactions(conn, config: dict[str, str]):
    raw_table = config["raw_table"]
    staging_table = config["staging_table"]
    invoice_key = config["invoice_key"]
    unit_price_key = config["unit_price_key"]
    customer_id_key = config["customer_id_key"]

    with conn.cursor() as cur:
        cur.execute(
            f"""
            WITH normalized AS (
                SELECT
                    id AS raw_id,
                    source_dataset,
                    source_file,
                    source_sheet,
                    row_number AS source_row_number,
                    NULLIF(BTRIM(payload ->> '{invoice_key}'), '') AS invoice_no,
                    NULLIF(BTRIM(payload ->> 'StockCode'), '') AS stock_code,
                    NULLIF(BTRIM(payload ->> 'Description'), '') AS description,
                    NULLIF(BTRIM(payload ->> 'Quantity'), '') AS quantity_text,
                    NULLIF(BTRIM(payload ->> 'InvoiceDate'), '') AS invoice_date_text,
                    NULLIF(BTRIM(payload ->> '{unit_price_key}'), '') AS unit_price_text,
                    NULLIF(BTRIM(payload ->> '{customer_id_key}'), '') AS customer_id_text,
                    NULLIF(BTRIM(payload ->> 'Country'), '') AS country
                FROM {RAW_SCHEMA}.{raw_table}
            ),
            typed AS (
                SELECT
                    *,
                    CASE
                        WHEN quantity_text ~ '^-?[0-9]+(\\.0+)?$'
                            THEN quantity_text::NUMERIC::INTEGER
                    END AS quantity,
                    CASE
                        WHEN invoice_date_text ~ '^[0-9]{{1,2}}/[0-9]{{1,2}}/[0-9]{{4}} [0-9]{{1,2}}:[0-9]{{2}}$'
                            THEN TO_TIMESTAMP(invoice_date_text, 'MM/DD/YYYY HH24:MI')::TIMESTAMP
                        WHEN invoice_date_text ~ '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}} [0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}$'
                            THEN TO_TIMESTAMP(invoice_date_text, 'YYYY-MM-DD HH24:MI:SS')::TIMESTAMP
                    END AS invoice_date,
                    CASE
                        WHEN unit_price_text ~ '^-?[0-9]+(\\.[0-9]+)?$'
                            THEN unit_price_text::NUMERIC(14, 4)
                    END AS unit_price,
                    CASE
                        WHEN customer_id_text ~ '^[0-9]+(\\.0+)?$'
                            THEN customer_id_text::NUMERIC::BIGINT
                    END AS customer_id
                FROM normalized
            ),
            clean AS (
                SELECT
                    raw_id,
                    source_dataset,
                    source_file,
                    source_sheet,
                    source_row_number,
                    invoice_no,
                    stock_code,
                    description,
                    quantity,
                    invoice_date,
                    unit_price,
                    customer_id,
                    country,
                    COALESCE(invoice_no LIKE 'C%%', FALSE) OR COALESCE(quantity < 0, FALSE) AS is_cancelled,
                    CASE
                        WHEN quantity IS NOT NULL AND unit_price IS NOT NULL
                            THEN quantity * unit_price
                    END AS line_total,
                    TO_JSONB(
                        ARRAY_REMOVE(
                            ARRAY[
                                CASE WHEN invoice_no IS NULL THEN 'missing_invoice_no' END,
                                CASE WHEN stock_code IS NULL THEN 'missing_stock_code' END,
                                CASE WHEN description IS NULL THEN 'missing_description' END,
                                CASE WHEN quantity_text IS NOT NULL AND quantity IS NULL THEN 'invalid_quantity' END,
                                CASE WHEN invoice_date_text IS NOT NULL AND invoice_date IS NULL THEN 'invalid_invoice_date' END,
                                CASE WHEN unit_price_text IS NOT NULL AND unit_price IS NULL THEN 'invalid_unit_price' END,
                                CASE WHEN customer_id_text IS NOT NULL AND customer_id IS NULL THEN 'invalid_customer_id' END,
                                CASE WHEN customer_id IS NULL THEN 'missing_customer_id' END,
                                CASE WHEN country IS NULL THEN 'missing_country' END,
                                CASE WHEN quantity < 0 THEN 'negative_quantity' END,
                                CASE WHEN unit_price < 0 THEN 'negative_unit_price' END,
                                CASE WHEN invoice_no LIKE 'C%%' THEN 'cancelled_invoice' END
                            ],
                            NULL
                        )
                    ) AS data_quality_flags
                FROM typed
            )
            INSERT INTO {STAGING_SCHEMA}.{staging_table} (
                raw_id,
                source_dataset,
                source_file,
                source_sheet,
                source_row_number,
                invoice_no,
                stock_code,
                description,
                quantity,
                invoice_date,
                unit_price,
                customer_id,
                country,
                is_cancelled,
                line_total,
                data_quality_flags,
                transformed_at
            )
            SELECT
                raw_id,
                source_dataset,
                source_file,
                source_sheet,
                source_row_number,
                invoice_no,
                stock_code,
                description,
                quantity,
                invoice_date,
                unit_price,
                customer_id,
                country,
                is_cancelled,
                line_total,
                data_quality_flags,
                NOW()
            FROM clean
            ON CONFLICT (raw_id) DO UPDATE SET
                source_dataset = EXCLUDED.source_dataset,
                source_file = EXCLUDED.source_file,
                source_sheet = EXCLUDED.source_sheet,
                source_row_number = EXCLUDED.source_row_number,
                invoice_no = EXCLUDED.invoice_no,
                stock_code = EXCLUDED.stock_code,
                description = EXCLUDED.description,
                quantity = EXCLUDED.quantity,
                invoice_date = EXCLUDED.invoice_date,
                unit_price = EXCLUDED.unit_price,
                customer_id = EXCLUDED.customer_id,
                country = EXCLUDED.country,
                is_cancelled = EXCLUDED.is_cancelled,
                line_total = EXCLUDED.line_total,
                data_quality_flags = EXCLUDED.data_quality_flags,
                transformed_at = NOW();
            """
        )
    conn.commit()
