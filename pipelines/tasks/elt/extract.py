import os
import tempfile
from pathlib import Path


KAGGLE_SOURCES = [
    {
        "dataset": "carrie1/ecommerce-data",
        "files": ["data.csv"],
    },
    {
        "dataset": "lakshmi25npathi/online-retail-dataset",
        "files": ["online_retail_II.xlsx"],
    },
]


def extract_kaggle_data(source_key: str | None = None) -> list[dict[str, str]]:
    """Descarga las fuentes desde Kaggle y retorna las rutas generadas."""

    if not os.environ.get("KAGGLE_USERNAME") or not os.environ.get("KAGGLE_KEY"):
        raise ValueError("Error: No se encontraron las credenciales de Kaggle en las variables de entorno (.env)")

    from kaggle.api.kaggle_api_extended import KaggleApi

    api = KaggleApi()
    api.authenticate()

    base_path = Path(os.getenv("AIRFLOW_TMP_PATH", "/opt/airflow/tmp"))
    base_path.mkdir(parents=True, exist_ok=True)
    run_path = Path(tempfile.mkdtemp(prefix="kaggle_raw_", dir=base_path))
    extracted_files = []

    for source in KAGGLE_SOURCES:
        dataset = source["dataset"]
        if source_key and dataset != source_key:
            continue
        dataset_path = run_path / dataset.replace("/", "__")
        dataset_path.mkdir(parents=True, exist_ok=True)

        print(f"Descargando dataset Kaggle: {dataset}")
        api.dataset_download_files(
            dataset,
            path=str(dataset_path),
            unzip=True,
            force=True,
            quiet=True,
        )

        for file_name in source["files"]:
            file_path = dataset_path / file_name
            if not file_path.exists():
                raise FileNotFoundError(f"No se encontro {file_name} dentro del dataset {dataset}")

            extracted_files.append(
                {
                    "dataset": dataset,
                    "file_name": file_name,
                    "file_path": str(file_path),
                    "run_path": str(run_path),
                }
            )

    if not extracted_files:
        raise ValueError("No se extrajo informacion desde Kaggle")

    return extracted_files
