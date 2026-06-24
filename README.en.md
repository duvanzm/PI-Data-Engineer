# DataMart Local Data Platform

Local data platform for DataMart S.A.S., a Colombian e-commerce company that needs to automate sales, returns, product catalog, and analytical reporting across Colombia, Mexico, and Peru.

The project runs locally with Docker and uses Apache Airflow, Celery, RabbitMQ, PostgreSQL, and an internal Product Catalog API.

## Goal

Build DataMart's first data pipeline to move operational data into an analytical repository that business teams can query.

The main pipeline downloads data from Kaggle, loads RAW tables, transforms them into STAGING, and builds a star-schema Data Mart.

## Technology Stack

- Docker and Docker Compose: reproducible local execution.
- Apache Airflow 3.2: pipeline orchestration.
- CeleryExecutor: distributed task execution.
- RabbitMQ: Celery message broker.
- PostgreSQL 15: Airflow metadata and analytical repository.
- Python: ELT logic, API, and EDA.
- Pandas: tabular data processing.
- SQLAlchemy and psycopg2: PostgreSQL connectivity.
- FastAPI: internal product catalog API.
- Kaggle API: source dataset extraction.
- YData Profiling: EDA report.
- SQL: transformations, mart model, and validations.

## Architecture

Main services:

- Airflow API Server: UI and DAG execution.
- Airflow Scheduler, DAG Processor, Triggerer, and Celery Workers.
- RabbitMQ: task broker.
- PostgreSQL Airflow: Airflow metadata database.
- PostgreSQL Data: analytical repository.
- Product API: internal product catalog API.
- EDA Report: YData Profiling report generator running inside Docker.

Data layers:

- `raw`: original rows stored as JSONB.
- `staging`: cleaned and typed data.
- `mart`: star schema for analytical consumption.

Main mart tables:

- `mart.dim_product`
- `mart.dim_customer`
- `mart.dim_country`
- `mart.dim_date`
- `mart.fact_transactions`
- `mart.fact_product_daily`
- `mart.rejected_transactions`

## Project Architecture

```text
local-platform/
├── docker-compose.yml        # Complete local stack
├── Dockerfile                # Airflow image with pipeline dependencies
├── .env.example              # Base environment variables
├── pipelines/
│   ├── dags/                 # Airflow DAGs
│   ├── tasks/elt/            # Extraction, RAW load, staging, and mart logic
│   └── resources/            # Static product catalog
├── product_api/              # Internal catalog API
├── sql/                      # Validation queries
├── eda/                      # EDA script and reports
├── ddl/                      # Reference SQL scripts
└── docs/                     # Technical documentation
```

Data flow:

```mermaid
flowchart LR
    A[Kaggle datasets] --> B[Airflow DAG kaggle_to_raw_etl]
    B --> C[RAW PostgreSQL JSONB]
    C --> D[STAGING cleaned tables]
    D --> E[MART star schema]
    F[Product API or CSV catalog] --> E
    E --> G[BI / SQL validation / EDA]
```

## MART Model

![MART Model](img_model.png)

## Requirements

- Docker Desktop.
- Docker Compose v2.
- Kaggle account with API token.
- Available ports: `8080`, `5555`, `15672`, `5432`, `5433`, `8000`.

## Quick Start

1. Clone the repository:

```powershell
git clone <REPOSITORY_URL>
cd local-platform
```

2. Create `.env`:

```powershell
Copy-Item .env.example .env
```

On Linux/macOS:

```bash
cp .env.example .env
```

3. Edit `.env` and configure Kaggle:

```env
KAGGLE_USERNAME=your_kaggle_username
KAGGLE_KEY=your_kaggle_api_key
```

4. Start the environment:

```powershell
docker compose up -d --build
```

5. Check services:

```powershell
docker compose ps
```

`airflow-init` should be `Exited (0)`. The other services should be `running` or `healthy`.

## Access

Airflow:

```text
http://localhost:8080
username: admin
password: admin
```

Flower:

```text
http://localhost:5555
```

RabbitMQ:

```text
http://localhost:15672
username: airflow
password: airflow
```

Analytical PostgreSQL:

```text
host: localhost
port: 5433
database: pi_data
username: duvan_pi
password: duavan123*
```

## Validate Connections and Variables

Validate the warehouse connection:

```powershell
docker compose exec airflow-apiserver airflow connections get warehouse_postgres
```

It should point to:

```text
postgres-data:5432/pi_data
```

Validate operational variables:

```powershell
docker compose exec airflow-apiserver airflow variables get PRODUCT_CATALOG_MODE
docker compose exec airflow-apiserver airflow variables get PRODUCT_API_URL
docker compose exec airflow-apiserver airflow variables get PIPELINE_BATCH_LIMIT
```

Expected values:

```text
PRODUCT_CATALOG_MODE=static
PRODUCT_API_URL=http://product-api:8000
PIPELINE_BATCH_LIMIT=0
```

They are also injected from `.env` as `AIRFLOW_VAR_*` inside Docker.

## Run the Pipeline

1. Open Airflow:

```text
http://localhost:8080
```

2. Enable and manually trigger the DAG:

```text
kaggle_to_raw_etl
```

DAG flow:

```text
Kaggle -> RAW -> STAGING -> MART
```

Sources:

- `carrie1/ecommerce-data`
- `lakshmi25npathi/online-retail-dataset`

## Verify Data in the Analytical Repository

Run queries from the PostgreSQL container:

```powershell
docker compose exec postgres-data psql -U duvan_pi -d pi_data -c "SELECT COUNT(*) FROM mart.fact_transactions;"
docker compose exec postgres-data psql -U duvan_pi -d pi_data -c "SELECT COUNT(*) FROM mart.fact_product_daily;"
docker compose exec postgres-data psql -U duvan_pi -d pi_data -c "SELECT * FROM mart.rejected_transactions LIMIT 20;"
```

You can also use:

```text
sql/validation_queries.sql
```

## EDA Report Without Local Installs

After running the DAG:

```powershell
docker compose run --rm eda-report
```

The report is generated at:

```text
eda/reports/raw_ydata_profile.html
```

More details:

```text
docs/eda_report.md
```

## Product Catalog

The mart supports two catalog modes:

```env
PRODUCT_CATALOG_MODE=static
```

Uses:

```text
pipelines/resources/product_catalog.csv
```

Or:

```env
PRODUCT_CATALOG_MODE=api
PRODUCT_API_URL=http://product-api:8000
```

If the API fails, the pipeline automatically falls back to the static CSV.

## Stop or Reset

Stop without deleting data:

```powershell
docker compose down
```

Full reset, deletes volumes:

```powershell
docker compose down -v
```

## Troubleshooting

If Airflow does not start:

```powershell
docker compose logs airflow-init
```

If the DAG fails during extraction, check Kaggle:

```env
KAGGLE_USERNAME
KAGGLE_KEY
```

If there is no data in `mart`, confirm the DAG finished with `success`.

If ports are already in use, update the port mappings in `docker-compose.yml`.

## Improvements and Scaling Opportunities

- Move `.env` secrets to a secrets manager for production environments.
- Split `dev`, `qa`, and `prod` environments with dedicated Compose files or infrastructure.
- Replace Kaggle datasets with real operational sources or S3/Data Lake storage.
- Add automated data quality tests, schema contracts, and row-count validations.
- Add observability: alerts, DAG metrics, error tracing, and cost monitoring.
- Scale Celery workers by workload and separate queues by processing type.
- Version database migrations with a tool such as Alembic or Flyway.
- Publish the mart to a BI tool and add a semantic layer for official metrics.

## Additional Documentation

- [Technical decisions](docs/technical_decisions.md): model, business rules, and idempotency.
- [Business answers](docs/business_questions.md): business questions and SQL queries.
- [EDA report](docs/eda_report.md): Docker-based EDA generation.
- [EDA cleaning rationale](docs/eda_cleaning_decisions.md): decisions made from the exploratory analysis.
- [Validation queries](sql/validation_queries.sql): mart validation.
