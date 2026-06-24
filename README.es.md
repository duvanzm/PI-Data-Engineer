# DataMart Local Data Platform

Plataforma local de datos para DataMart S.A.S., una empresa colombiana de e-commerce que necesita automatizar la consolidacion de ventas, devoluciones, catalogo de productos y metricas analiticas para Colombia, Mexico y Peru.

El proyecto levanta con Docker una arquitectura de ingesta y transformacion basada en Apache Airflow, Celery, RabbitMQ, PostgreSQL y una API interna de catalogo de productos.

## Objetivo

Construir el primer pipeline de datos de DataMart para mover informacion desde fuentes operacionales hasta un repositorio analitico consultable por negocio.

El pipeline principal descarga datos desde Kaggle, los carga en RAW, los transforma a STAGING y construye un Data Mart en esquema estrella.

## Stack tecnologico

- Docker y Docker Compose: ejecucion local reproducible.
- Apache Airflow 3.2: orquestacion del pipeline.
- CeleryExecutor: ejecucion distribuida de tareas.
- RabbitMQ: broker de mensajes para Celery.
- PostgreSQL 15: metadata de Airflow y repositorio analitico.
- Python: logica ELT, API y EDA.
- Pandas: procesamiento tabular.
- SQLAlchemy y psycopg2: conexion a PostgreSQL.
- FastAPI: API interna de catalogo de productos.
- Kaggle API: extraccion de datasets fuente.
- YData Profiling: reporte EDA.
- SQL: transformaciones, modelo mart y validaciones.

## Arquitectura

Servicios principales:

- Airflow API Server: UI y ejecucion de DAGs.
- Airflow Scheduler, DAG Processor, Triggerer y Workers Celery.
- RabbitMQ: broker de tareas.
- PostgreSQL Airflow: metadata de Airflow.
- PostgreSQL Data: repositorio analitico.
- Product API: API interna de catalogo.
- EDA Report: generador de reportes YData Profiling dentro de Docker.

Capas de datos:

- `raw`: filas originales en JSONB.
- `staging`: datos limpios y tipados.
- `mart`: modelo estrella para consumo analitico.

Tablas principales del mart:

- `mart.dim_product`
- `mart.dim_customer`
- `mart.dim_country`
- `mart.dim_date`
- `mart.fact_transactions`
- `mart.fact_product_daily`
- `mart.rejected_transactions`

## Arquitectura del proyecto

```text
local-platform/
├── docker-compose.yml        # Stack local completo
├── Dockerfile                # Imagen Airflow con dependencias del pipeline
├── .env.example              # Variables base para levantar el entorno
├── pipelines/
│   ├── dags/                 # DAGs de Airflow
│   ├── tasks/elt/            # Extraccion, carga RAW, staging y mart
│   └── resources/            # Catalogo estatico de productos
├── product_api/              # API interna de catalogo
├── sql/                      # Consultas de validacion
├── eda/                      # Script y reportes EDA
├── ddl/                      # Scripts SQL de referencia
└── docs/                     # Documentacion tecnica
```

Flujo de datos:

```mermaid
flowchart LR
    A[Kaggle datasets] --> B[Airflow DAG kaggle_to_raw_etl]
    B --> C[RAW PostgreSQL JSONB]
    C --> D[STAGING cleaned tables]
    D --> E[MART star schema]
    F[Product API or CSV catalog] --> E
    E --> G[BI / SQL validation / EDA]
```

## Modelo MART

![Modelo MART](img_model.png)

## Requisitos

- Docker Desktop.
- Docker Compose v2.
- Cuenta de Kaggle con API token.
- Puertos libres: `8080`, `5555`, `15672`, `5432`, `5433`, `8000`.

## Inicio rapido

1. Clonar el repositorio:

```powershell
git clone <URL_DEL_REPOSITORIO>
cd local-platform
```

2. Crear `.env`:

```powershell
Copy-Item .env.example .env
```

En Linux/macOS:

```bash
cp .env.example .env
```

3. Editar `.env` y configurar Kaggle:

```env
KAGGLE_USERNAME=tu_usuario_kaggle
KAGGLE_KEY=tu_kaggle_api_key
```

4. Levantar el entorno:

```powershell
docker compose up -d --build
```

5. Revisar servicios:

```powershell
docker compose ps
```

`airflow-init` debe quedar en `Exited (0)`. Los demas servicios deben quedar `running` o `healthy`.

## Accesos

Airflow:

```text
http://localhost:8080
usuario: admin
clave: admin
```

Flower:

```text
http://localhost:5555
```

RabbitMQ:

```text
http://localhost:15672
usuario: airflow
clave: airflow
```

Postgres analitico:

```text
host: localhost
puerto: 5433
database: pi_data
usuario: duvan_pi
clave: duavan123*
```

## Validar Connections y Variables

Validar la connection del warehouse:

```powershell
docker compose exec airflow-apiserver airflow connections get warehouse_postgres
```

Debe apuntar a:

```text
postgres-data:5432/pi_data
```

Validar variables operativas:

```powershell
docker compose exec airflow-apiserver airflow variables get PRODUCT_CATALOG_MODE
docker compose exec airflow-apiserver airflow variables get PRODUCT_API_URL
docker compose exec airflow-apiserver airflow variables get PIPELINE_BATCH_LIMIT
```

Valores esperados:

```text
PRODUCT_CATALOG_MODE=static
PRODUCT_API_URL=http://product-api:8000
PIPELINE_BATCH_LIMIT=0
```

Tambien se configuran desde `.env` como `AIRFLOW_VAR_*` dentro de Docker.

## Ejecutar el pipeline

1. Abrir Airflow:

```text
http://localhost:8080
```

2. Activar y ejecutar manualmente el DAG:

```text
kaggle_to_raw_etl
```

Flujo del DAG:

```text
Kaggle -> RAW -> STAGING -> MART
```

Fuentes:

- `carrie1/ecommerce-data`
- `lakshmi25npathi/online-retail-dataset`

## Verificar datos en el repositorio analitico

Ejecutar consultas desde el contenedor de Postgres:

```powershell
docker compose exec postgres-data psql -U duvan_pi -d pi_data -c "SELECT COUNT(*) FROM mart.fact_transactions;"
docker compose exec postgres-data psql -U duvan_pi -d pi_data -c "SELECT COUNT(*) FROM mart.fact_product_daily;"
docker compose exec postgres-data psql -U duvan_pi -d pi_data -c "SELECT * FROM mart.rejected_transactions LIMIT 20;"
```

Tambien puedes usar:

```text
sql/validation_queries.sql
```

## Reporte EDA sin instalar dependencias

Despues de ejecutar el DAG:

```powershell
docker compose run --rm eda-report
```

El reporte queda en:

```text
eda/reports/raw_ydata_profile.html
```

Mas detalle:

```text
docs/eda_report.md
```

## Catalogo de productos

El mart puede usar dos modos:

```env
PRODUCT_CATALOG_MODE=static
```

Usa:

```text
pipelines/resources/product_catalog.csv
```

O:

```env
PRODUCT_CATALOG_MODE=api
PRODUCT_API_URL=http://product-api:8000
```

Si la API falla, el pipeline usa automaticamente el CSV estatico.

## Apagar o reiniciar

Apagar sin borrar datos:

```powershell
docker compose down
```

Reset completo, borra volumenes:

```powershell
docker compose down -v
```

## Troubleshooting

Si Airflow no inicia:

```powershell
docker compose logs airflow-init
```

Si el DAG falla en extraccion, revisar Kaggle:

```env
KAGGLE_USERNAME
KAGGLE_KEY
```

Si no hay datos en `mart`, revisar que el DAG haya terminado en `success`.

Si los puertos estan ocupados, cambiar los mapeos en `docker-compose.yml`.

## Aspectos a mejorar o escalar

- Mover secretos de `.env` a un gestor de secretos para ambientes productivos.
- Separar ambientes `dev`, `qa` y `prod` con archivos Compose o infraestructura dedicada.
- Reemplazar datasets Kaggle por fuentes operacionales reales o almacenamiento tipo S3/Data Lake.
- Agregar tests automatizados de calidad de datos, contratos de esquema y validaciones de conteos.
- Implementar observabilidad: alertas, metricas de DAGs, trazabilidad de errores y monitoreo de costos.
- Escalar workers Celery segun volumen y separar colas por tipo de carga.
- Versionar migraciones de base de datos con una herramienta como Alembic/Flyway.
- Publicar el mart en una herramienta BI y agregar semantic layer para metricas oficiales.

## Documentacion adicional

- [Decisiones tecnicas](docs/technical_decisions.md): modelo, reglas de negocio e idempotencia.
- [Respuestas de negocio](docs/business_questions.md): preguntas de negocio y consultas SQL.
- [Reporte EDA](docs/eda_report.md): generacion del EDA en Docker.
- [Justificacion EDA para limpieza](docs/eda_cleaning_decisions.md): decisiones tomadas a partir del analisis exploratorio.
- [Consultas de validacion](sql/validation_queries.sql): validacion del mart.
