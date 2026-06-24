from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta
from pathlib import Path

try:
    from airflow.sdk import dag, task
except ImportError:
    from airflow.decorators import dag, task


logger = logging.getLogger(__name__)

PIPELINES_PATH = os.getenv("PIPELINES_PATH", str(Path(__file__).resolve().parents[1]))
AIRFLOW_TMP_PATH = Path(os.getenv("AIRFLOW_TMP_PATH", "/opt/airflow/tmp"))

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
}


@dag(
    dag_id="kaggle_to_raw_etl",
    description="Pipeline que descarga datasets de Kaggle y construye capas RAW y staging en Postgres",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["kaggle", "raw", "staging", "mart", "postgres"],
)
def kaggle_to_raw_etl_dag():
    def _ensure_path():
        import sys

        if PIPELINES_PATH not in sys.path:
            sys.path.insert(0, PIPELINES_PATH)

    @task(task_id="extract_ecommerce_data")
    def extract_ecommerce_data_task() -> list[dict[str, str]]:
        _ensure_path()
        from tasks.elt.extract import extract_kaggle_data

        AIRFLOW_TMP_PATH.mkdir(parents=True, exist_ok=True)
        files = extract_kaggle_data("carrie1/ecommerce-data")
        logger.info("Archivos ecommerce descargados: %s", files)
        return files

    @task(task_id="extract_online_retail")
    def extract_online_retail_task() -> list[dict[str, str]]:
        _ensure_path()
        from tasks.elt.extract import extract_kaggle_data

        AIRFLOW_TMP_PATH.mkdir(parents=True, exist_ok=True)
        files = extract_kaggle_data("lakshmi25npathi/online-retail-dataset")
        logger.info("Archivos online retail descargados: %s", files)
        return files

    @task(task_id="load_ecommerce_to_raw")
    def load_to_raw_task(files: list[dict[str, str]]):
        _ensure_path()
        from tasks.elt.load_raw import load_kaggle_files_to_raw

        load_kaggle_files_to_raw(files)

    @task(task_id="transform_to_staging")
    def transform_to_staging_task():
        _ensure_path()
        from tasks.elt.transform_staging import transform_raw_to_staging

        transform_raw_to_staging()

    @task(task_id="load_online_retail_to_raw")
    def load_online_retail_to_raw_task(files: list[dict[str, str]]):
        _ensure_path()
        from tasks.elt.load_raw import load_kaggle_files_to_raw

        load_kaggle_files_to_raw(files)

    @task(task_id="build_consumption_mart")
    def build_consumption_mart_task():
        _ensure_path()
        from tasks.elt.build_mart import build_mart

        build_mart()

    ecommerce_files = extract_ecommerce_data_task()
    online_retail_files = extract_online_retail_task()
    ecommerce_raw = load_to_raw_task(ecommerce_files)
    online_retail_raw = load_online_retail_to_raw_task(online_retail_files)
    staged = transform_to_staging_task()
    mart = build_consumption_mart_task()

    [ecommerce_raw, online_retail_raw] >> staged >> mart


kaggle_to_raw_etl_dag()
