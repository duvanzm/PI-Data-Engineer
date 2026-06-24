from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy import text
from sqlalchemy.engine import URL


REPORT_PATH = Path(os.getenv("EDA_REPORT_PATH", "eda/reports/raw_ydata_profile.html"))
SAMPLE_ROWS = int(os.getenv("EDA_SAMPLE_ROWS", "50000"))
EDA_SOURCE = os.getenv("EDA_SOURCE", "all")

RAW_SOURCE_TABLES = {
    "ecommerce": "raw.ecommerce_data_rows",
    "online_retail": "raw.online_retail_rows",
}


def main():
    try:
        from ydata_profiling import ProfileReport
    except ImportError as exc:
        raise SystemExit(
            "YData Profiling no esta instalado. Instala dependencias con: "
            "pip install ydata-profiling sqlalchemy psycopg2-binary pandas"
        ) from exc

    raw_df = _read_raw_rows()
    if raw_df.empty:
        raise SystemExit("No hay filas RAW para analizar.")

    profile_df = _add_quality_columns(_expand_payload(raw_df))
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

    report = ProfileReport(
        profile_df,
        title="EDA RAW DataMart - YData Profiling",
        explorative=True,
        missing_diagrams={"bar": True, "matrix": True, "heatmap": True},
    )
    report.to_file(str(REPORT_PATH))
    print(f"Reporte YData Profiling generado en: {REPORT_PATH}")


def _read_raw_rows() -> pd.DataFrame:
    engine = create_engine(_database_url())
    params = {"limit": SAMPLE_ROWS}

    if EDA_SOURCE != "all":
        if EDA_SOURCE not in RAW_SOURCE_TABLES:
            valid_sources = ", ".join(["all", *RAW_SOURCE_TABLES.keys()])
            raise SystemExit(f"EDA_SOURCE invalido. Usa uno de: {valid_sources}")

        query = _single_source_query(EDA_SOURCE, RAW_SOURCE_TABLES[EDA_SOURCE])
        return pd.read_sql_query(text(query), engine, params=params)

    query = "\nUNION ALL\n".join(
        _single_source_select(source_alias, table_name)
        for source_alias, table_name in RAW_SOURCE_TABLES.items()
    )
    return pd.read_sql_query(text(f"{query}\nORDER BY source_alias, raw_id\nLIMIT :limit"), engine, params=params)


def _single_source_query(source_alias: str, table_name: str) -> str:
    return f"""
        {_single_source_select(source_alias, table_name)}
        ORDER BY raw_id
        LIMIT :limit
    """


def _single_source_select(source_alias: str, table_name: str) -> str:
    return f"""
        SELECT
            '{source_alias}' AS source_alias,
            id AS raw_id,
            source_dataset,
            source_file,
            source_sheet,
            row_number AS source_row_number,
            payload
        FROM {table_name}
    """


def _database_url() -> str:
    user = os.getenv("DATA_DB_USER", "duvan_pi")
    password = os.getenv("DATA_DB_PASSWORD", "duavan123*")
    host = os.getenv("EDA_DB_HOST", "localhost")
    port = os.getenv("EDA_DB_PORT", "5433")
    dbname = os.getenv("DATA_DB_NAME", "pi_data")
    return URL.create(
        "postgresql+psycopg2",
        username=user,
        password=password,
        host=host,
        port=int(port),
        database=dbname,
    )


def _expand_payload(raw_df: pd.DataFrame) -> pd.DataFrame:
    payload = raw_df["payload"].map(_parse_payload)
    payload_df = pd.json_normalize(payload)
    metadata_df = raw_df.drop(columns=["payload"]).reset_index(drop=True)
    return pd.concat([metadata_df, payload_df], axis=1)


def _parse_payload(value):
    if isinstance(value, dict):
        return value

    if isinstance(value, str):
        return json.loads(value)

    return {}


def _add_quality_columns(df: pd.DataFrame) -> pd.DataFrame:
    result = df.copy()

    invoice_no = _first_existing(result, ["InvoiceNo", "Invoice", "invoice_no"])
    stock_code = _first_existing(result, ["StockCode", "stock_code"])
    description = _first_existing(result, ["Description", "description"])
    quantity = _first_existing(result, ["Quantity", "quantity"])
    unit_price = _first_existing(result, ["UnitPrice", "Price", "unit_price"])
    customer_id = _first_existing(result, ["CustomerID", "Customer ID", "customer_id"])
    invoice_date = _first_existing(result, ["InvoiceDate", "invoice_date"])

    quantity_num = pd.to_numeric(quantity, errors="coerce")
    unit_price_num = pd.to_numeric(unit_price, errors="coerce")
    invoice_date_dt = pd.to_datetime(invoice_date, errors="coerce")
    stock_text = stock_code.astype("string")
    description_text = description.astype("string")

    result["profile_normalized_product_code"] = stock_text.str.replace(" ", "", regex=False).str.upper()
    result["profile_missing_invoice_no"] = _is_blank(invoice_no)
    result["profile_missing_product_code"] = _is_blank(stock_code)
    result["profile_missing_description"] = _is_blank(description)
    result["profile_missing_customer_id"] = _is_blank(customer_id)
    result["profile_invalid_quantity"] = quantity_num.isna()
    result["profile_invalid_unit_price"] = unit_price_num.isna()
    result["profile_invalid_invoice_date"] = invoice_date_dt.isna()
    result["profile_is_return_or_adjustment"] = quantity_num.le(0) | invoice_no.astype("string").str.startswith("C", na=False)
    result["profile_non_standard_product_code"] = stock_text.notna() & stock_text.ne(result["profile_normalized_product_code"])
    result["profile_non_standard_description"] = (
        description_text.notna()
        & (
            description_text.ne(description_text.str.strip())
            | description_text.str.contains(r"\s{2,}", regex=True, na=False)
        )
    )
    result["profile_missing_required_fields_count"] = pd.concat(
        [
            result["profile_missing_invoice_no"],
            result["profile_missing_product_code"],
            result["profile_invalid_quantity"],
            result["profile_invalid_unit_price"],
            result["profile_invalid_invoice_date"],
        ],
        axis=1,
    ).sum(axis=1)

    return result


def _first_existing(df: pd.DataFrame, candidates: list[str]) -> pd.Series:
    for column in candidates:
        if column in df.columns:
            return df[column]
    return pd.Series([pd.NA] * len(df), index=df.index, dtype="object")


def _is_blank(series: pd.Series) -> pd.Series:
    return series.isna() | series.astype("string").str.strip().eq("")


if __name__ == "__main__":
    main()
