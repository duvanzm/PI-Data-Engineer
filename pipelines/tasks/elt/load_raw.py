import json
import os
import shutil
from pathlib import Path

import pandas as pd
from airflow.providers.postgres.hooks.postgres import PostgresHook
from openpyxl import load_workbook
from psycopg2.extras import Json, execute_values


CONN_ID = os.getenv("RAW_DB_CONN_ID", "warehouse_postgres")
TARGET_SCHEMA = "raw"
CHUNK_SIZE = 10000

SOURCE_TABLES = {
    ("carrie1/ecommerce-data", "data.csv"): "ecommerce_data_rows",
    ("lakshmi25npathi/online-retail-dataset", "online_retail_II.xlsx"): "online_retail_rows",
}


def load_kaggle_files_to_raw(files: list[dict[str, str]]):
    """Guarda filas crudas de Kaggle como JSONB para transformarlas despues."""

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    conn = hook.get_conn()

    try:
        for item in files:
            file_path = Path(item["file_path"])
            table_name = _target_table_for(item)
            print(f"Cargando archivo RAW: {file_path}")
            _create_raw_table(conn, table_name)

            if file_path.suffix.lower() == ".csv":
                _load_csv(conn, file_path, item, table_name)
            elif file_path.suffix.lower() in {".xls", ".xlsx"}:
                _load_excel(conn, file_path, item, table_name)
            else:
                raise ValueError(f"Formato no soportado: {file_path}")
    finally:
        for run_path in {item["run_path"] for item in files if item.get("run_path")}:
            shutil.rmtree(run_path, ignore_errors=True)
        conn.close()


def _target_table_for(item: dict[str, str]) -> str:
    key = (item["dataset"], item["file_name"])
    try:
        return SOURCE_TABLES[key]
    except KeyError as exc:
        raise ValueError(f"No hay tabla RAW configurada para la fuente: {key}") from exc


def _create_raw_table(conn, table_name: str):
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA};")
        cur.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {TARGET_SCHEMA}.{table_name} (
                id BIGSERIAL PRIMARY KEY,
                source_dataset TEXT NOT NULL,
                source_file TEXT NOT NULL,
                source_sheet TEXT NOT NULL DEFAULT '',
                row_number BIGINT,
                payload JSONB NOT NULL,
                loaded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            """
        )
        cur.execute(
            f"""
            CREATE UNIQUE INDEX IF NOT EXISTS ux_{table_name}_source_row
            ON {TARGET_SCHEMA}.{table_name} (source_dataset, source_file, source_sheet, row_number);
            """
        )
    conn.commit()


def _load_csv(conn, file_path: Path, item: dict[str, str], table_name: str):
    row_number = 1
    for chunk in pd.read_csv(file_path, chunksize=CHUNK_SIZE, encoding="latin1"):
        rows = chunk.astype(object).where(pd.notna(chunk), None).to_dict("records")
        _insert_rows(conn, table_name, item, None, rows, row_number)
        row_number += len(rows)


def _load_excel(conn, file_path: Path, item: dict[str, str], table_name: str):
    workbook = load_workbook(file_path, read_only=True, data_only=True)
    try:
        for sheet in workbook.worksheets:
            rows = sheet.iter_rows(values_only=True)
            headers = next(rows, None)
            if not headers:
                continue

            batch = []
            row_number = 1
            for values in rows:
                batch.append(dict(zip(headers, values)))
                if len(batch) >= CHUNK_SIZE:
                    _insert_rows(conn, table_name, item, sheet.title, batch, row_number)
                    row_number += len(batch)
                    batch = []

            if batch:
                _insert_rows(conn, table_name, item, sheet.title, batch, row_number)
    finally:
        workbook.close()


def _insert_rows(
    conn,
    table_name: str,
    item: dict[str, str],
    sheet_name: str | None,
    rows: list[dict],
    start_row: int,
):
    values = [
        (
            item["dataset"],
            item["file_name"],
            sheet_name or "",
            index,
            Json(
                _clean_json_value(row),
                dumps=lambda value: json.dumps(value, default=str, allow_nan=False),
            ),
        )
        for index, row in enumerate(rows, start=start_row)
    ]

    with conn.cursor() as cur:
        execute_values(
            cur,
            f"""
            INSERT INTO {TARGET_SCHEMA}.{table_name}
                (source_dataset, source_file, source_sheet, row_number, payload)
            VALUES %s
            ON CONFLICT (
                source_dataset,
                source_file,
                source_sheet,
                row_number
            ) DO UPDATE SET
                payload = EXCLUDED.payload,
                loaded_at = NOW()
            """,
            values,
            page_size=1000,
        )
    conn.commit()


def _clean_json_value(value):
    if isinstance(value, dict):
        return {str(key): _clean_json_value(item) for key, item in value.items()}

    if isinstance(value, (list, tuple, set)):
        return [_clean_json_value(item) for item in value]

    if value is None:
        return None

    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass

    return value
