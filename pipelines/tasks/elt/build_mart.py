import csv
import os
from pathlib import Path

import requests
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook
from psycopg2.extras import execute_values


CONN_ID = os.getenv("RAW_DB_CONN_ID", "warehouse_postgres")
STATIC_CATALOG_PATH = Path(os.getenv("PRODUCT_CATALOG_PATH", "/opt/pipelines/resources/product_catalog.csv"))


def build_mart():
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    catalog = _load_product_catalog()

    with hook.get_conn() as conn:
        _create_mart_tables(conn)
        _load_catalog_temp(conn, catalog)
        _rebuild_mart(conn)


def _var(name: str, default: str) -> str:
    try:
        return Variable.get(name, default_var=os.getenv(name, default))
    except Exception:
        return os.getenv(name, default)


def _load_product_catalog() -> list[dict[str, str]]:
    mode = _var("PRODUCT_CATALOG_MODE", "static").lower()
    if mode == "api":
        try:
            return _load_product_catalog_from_api()
        except Exception as exc:
            print(f"No se pudo consumir API de productos, se usa CSV estatico: {exc}")
    return _load_product_catalog_from_csv()


def _load_product_catalog_from_api() -> list[dict[str, str]]:
    base_url = _var("PRODUCT_API_URL", "http://product-api:8000").rstrip("/")
    page = 1
    products = []
    while True:
        response = requests.get(f"{base_url}/products", params={"page": page, "page_size": 500}, timeout=10)
        response.raise_for_status()
        payload = response.json()
        items = payload.get("items", payload)
        products.extend(items)
        if len(items) < 500:
            return products
        page += 1


def _load_product_catalog_from_csv() -> list[dict[str, str]]:
    with STATIC_CATALOG_PATH.open(newline="", encoding="utf-8") as file:
        return list(csv.DictReader(file))


def _create_mart_tables(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE SCHEMA IF NOT EXISTS mart;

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
            """
        )
    conn.commit()


def _load_catalog_temp(conn, catalog: list[dict[str, str]]):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TEMP TABLE tmp_product_catalog (
                product_code TEXT PRIMARY KEY,
                product_name TEXT,
                category TEXT,
                supplier_origin_country TEXT,
                status TEXT
            ) ON COMMIT PRESERVE ROWS;
            """
        )
        rows = [
            (
                _normalize_code(item.get("code") or item.get("product_code")),
                item.get("name_normalized") or item.get("product_name") or "UNKNOWN PRODUCT",
                item.get("category") or "Uncategorized",
                item.get("supplier_origin_country") or "Unknown",
                item.get("status") or ("active" if str(item.get("active", "true")).lower() == "true" else "discontinued"),
            )
            for item in catalog
        ]
        execute_values(
            cur,
            """
            INSERT INTO tmp_product_catalog
                (product_code, product_name, category, supplier_origin_country, status)
            VALUES %s
            ON CONFLICT (product_code) DO UPDATE SET
                product_name = EXCLUDED.product_name,
                category = EXCLUDED.category,
                supplier_origin_country = EXCLUDED.supplier_origin_country,
                status = EXCLUDED.status
            """,
            rows,
        )


def _rebuild_mart(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            TRUNCATE
                mart.fact_product_daily,
                mart.fact_transactions,
                mart.rejected_transactions,
                mart.dim_date,
                mart.dim_country,
                mart.dim_customer,
                mart.dim_product
            RESTART IDENTITY;

            WITH unified AS (
                SELECT 'ecommerce' AS source_name, * FROM staging.ecommerce_transactions_clean
                UNION ALL
                SELECT 'online_retail' AS source_name, * FROM staging.online_retail_transactions_clean
            ),
            normalized AS (
                SELECT
                    *,
                    UPPER(REPLACE(COALESCE(stock_code, ''), ' ', '')) AS product_code,
                    COALESCE(customer_id, -1) AS customer_id_clean,
                    COALESCE(NULLIF(country, ''), 'Unknown') AS country_clean,
                    invoice_date AT TIME ZONE 'UTC' AS invoice_ts_utc,
                    ROW_NUMBER() OVER (
                        PARTITION BY invoice_no, UPPER(REPLACE(COALESCE(stock_code, ''), ' ', '')),
                            invoice_date::DATE, quantity, unit_price, COALESCE(customer_id, -1)
                        ORDER BY CASE source_name WHEN 'ecommerce' THEN 1 ELSE 2 END, raw_id
                    ) AS duplicate_rank
                FROM unified
            ),
            canonical_names AS (
                SELECT DISTINCT ON (product_code)
                    product_code,
                    INITCAP(LOWER(description)) AS canonical_product_name
                FROM normalized
                WHERE product_code <> '' AND description IS NOT NULL
                GROUP BY product_code, INITCAP(LOWER(description))
                ORDER BY product_code, COUNT(*) DESC, INITCAP(LOWER(description))
            ),
            rejected AS (
                SELECT source_name, raw_id, invoice_no, product_code, 'invalid_sale_unit_price' AS reason
                FROM normalized
                WHERE quantity > 0 AND COALESCE(unit_price, 0) <= 0
                UNION ALL
                SELECT source_name, raw_id, invoice_no, product_code, 'missing_product_code'
                FROM normalized
                WHERE product_code = ''
                UNION ALL
                SELECT source_name, raw_id, invoice_no, product_code, 'invalid_invoice_date'
                FROM normalized
                WHERE invoice_date IS NULL
                UNION ALL
                SELECT source_name, raw_id, invoice_no, product_code, 'missing_unit_price'
                FROM normalized
                WHERE unit_price IS NULL
                UNION ALL
                SELECT source_name, raw_id, invoice_no, product_code, 'duplicate_cross_source'
                FROM normalized
                WHERE duplicate_rank > 1
            ),
            accepted AS (
                SELECT n.*
                FROM normalized n
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM rejected r
                    WHERE r.source_name = n.source_name AND r.raw_id = n.raw_id
                )
            )
            INSERT INTO mart.rejected_transactions (source_name, raw_id, invoice_no, product_code, rejection_reason)
            SELECT source_name, raw_id, invoice_no, product_code, reason
            FROM rejected;

            WITH unified AS (
                SELECT 'ecommerce' AS source_name, * FROM staging.ecommerce_transactions_clean
                UNION ALL
                SELECT 'online_retail' AS source_name, * FROM staging.online_retail_transactions_clean
            ),
            normalized AS (
                SELECT
                    *,
                    UPPER(REPLACE(COALESCE(stock_code, ''), ' ', '')) AS product_code,
                    COALESCE(customer_id, -1) AS customer_id_clean,
                    COALESCE(NULLIF(country, ''), 'Unknown') AS country_clean,
                    invoice_date AT TIME ZONE 'UTC' AS invoice_ts_utc,
                    ROW_NUMBER() OVER (
                        PARTITION BY invoice_no, UPPER(REPLACE(COALESCE(stock_code, ''), ' ', '')),
                            invoice_date::DATE, quantity, unit_price, COALESCE(customer_id, -1)
                        ORDER BY CASE source_name WHEN 'ecommerce' THEN 1 ELSE 2 END, raw_id
                    ) AS duplicate_rank
                FROM unified
            ),
            accepted AS (
                SELECT *
                FROM normalized n
                WHERE product_code <> ''
                  AND invoice_date IS NOT NULL
                  AND unit_price IS NOT NULL
                  AND duplicate_rank = 1
                  AND NOT (quantity > 0 AND COALESCE(unit_price, 0) <= 0)
            ),
            canonical_names AS (
                SELECT DISTINCT ON (product_code)
                    product_code,
                    INITCAP(LOWER(description)) AS canonical_product_name
                FROM accepted
                WHERE description IS NOT NULL
                GROUP BY product_code, INITCAP(LOWER(description))
                ORDER BY product_code, COUNT(*) DESC, INITCAP(LOWER(description))
            )
            INSERT INTO mart.dim_product (product_code, product_name, category, supplier_origin_country, status)
            SELECT DISTINCT
                a.product_code,
                COALESCE(c.product_name, cn.canonical_product_name, 'Unknown Product') AS product_name,
                COALESCE(c.category, 'Uncategorized') AS category,
                COALESCE(c.supplier_origin_country, 'Unknown') AS supplier_origin_country,
                COALESCE(c.status, 'active') AS status
            FROM accepted a
            LEFT JOIN tmp_product_catalog c ON c.product_code = a.product_code
            LEFT JOIN canonical_names cn ON cn.product_code = a.product_code;

            INSERT INTO mart.dim_customer (customer_id, customer_label)
            SELECT DISTINCT customer_id_clean, CASE WHEN customer_id_clean = -1 THEN 'Unknown Customer' ELSE customer_id_clean::TEXT END
            FROM (
                SELECT COALESCE(customer_id, -1) AS customer_id_clean
                FROM staging.ecommerce_transactions_clean
                UNION
                SELECT COALESCE(customer_id, -1)
                FROM staging.online_retail_transactions_clean
            ) s;

            INSERT INTO mart.dim_country (country_name)
            SELECT DISTINCT COALESCE(NULLIF(country, ''), 'Unknown')
            FROM (
                SELECT country FROM staging.ecommerce_transactions_clean
                UNION
                SELECT country FROM staging.online_retail_transactions_clean
            ) s;

            WITH dates AS (
                SELECT DISTINCT invoice_date::DATE AS full_date FROM staging.ecommerce_transactions_clean WHERE invoice_date IS NOT NULL
                UNION
                SELECT DISTINCT invoice_date::DATE FROM staging.online_retail_transactions_clean WHERE invoice_date IS NOT NULL
            )
            INSERT INTO mart.dim_date (date_key, full_date, year, month, day)
            SELECT TO_CHAR(full_date, 'YYYYMMDD')::INTEGER, full_date,
                   EXTRACT(YEAR FROM full_date)::INTEGER,
                   EXTRACT(MONTH FROM full_date)::INTEGER,
                   EXTRACT(DAY FROM full_date)::INTEGER
            FROM dates;

            WITH unified AS (
                SELECT 'ecommerce' AS source_name, * FROM staging.ecommerce_transactions_clean
                UNION ALL
                SELECT 'online_retail' AS source_name, * FROM staging.online_retail_transactions_clean
            ),
            normalized AS (
                SELECT
                    *,
                    UPPER(REPLACE(COALESCE(stock_code, ''), ' ', '')) AS product_code,
                    COALESCE(customer_id, -1) AS customer_id_clean,
                    COALESCE(NULLIF(country, ''), 'Unknown') AS country_clean,
                    ROW_NUMBER() OVER (
                        PARTITION BY invoice_no, UPPER(REPLACE(COALESCE(stock_code, ''), ' ', '')),
                            invoice_date::DATE, quantity, unit_price, COALESCE(customer_id, -1)
                        ORDER BY CASE source_name WHEN 'ecommerce' THEN 1 ELSE 2 END, raw_id
                    ) AS duplicate_rank
                FROM unified
            ),
            accepted AS (
                SELECT *
                FROM normalized n
                WHERE product_code <> ''
                  AND invoice_date IS NOT NULL
                  AND unit_price IS NOT NULL
                  AND duplicate_rank = 1
                  AND NOT (quantity > 0 AND COALESCE(unit_price, 0) <= 0)
            )
            INSERT INTO mart.fact_transactions (
                source_name, raw_id, invoice_no, product_key, customer_key, country_key, date_key,
                quantity, unit_price, gross_revenue, transaction_type, is_return_or_adjustment, data_quality_flags
            )
            SELECT
                a.source_name,
                a.raw_id,
                a.invoice_no,
                p.product_key,
                c.customer_key,
                co.country_key,
                d.date_key,
                a.quantity,
                a.unit_price,
                a.quantity * a.unit_price,
                CASE WHEN a.quantity <= 0 THEN 'RETURN_OR_ADJUSTMENT' ELSE 'SALE' END,
                a.quantity <= 0,
                a.data_quality_flags
            FROM accepted a
            JOIN mart.dim_product p ON p.product_code = a.product_code
            JOIN mart.dim_customer c ON c.customer_id = a.customer_id_clean
            JOIN mart.dim_country co ON co.country_name = a.country_clean
            JOIN mart.dim_date d ON d.full_date = a.invoice_date::DATE;

            INSERT INTO mart.fact_product_daily (
                product_key, date_key, gross_sales_revenue, return_revenue, net_revenue, sales_quantity, return_quantity
            )
            SELECT
                product_key,
                date_key,
                SUM(CASE WHEN transaction_type = 'SALE' THEN gross_revenue ELSE 0 END),
                SUM(CASE WHEN transaction_type = 'RETURN_OR_ADJUSTMENT' THEN gross_revenue ELSE 0 END),
                SUM(gross_revenue),
                SUM(CASE WHEN transaction_type = 'SALE' THEN quantity ELSE 0 END),
                SUM(CASE WHEN transaction_type = 'RETURN_OR_ADJUSTMENT' THEN quantity ELSE 0 END)
            FROM mart.fact_transactions
            GROUP BY product_key, date_key;
            """
        )
    conn.commit()


def _normalize_code(value: str | None) -> str:
    return (value or "").replace(" ", "").upper()
