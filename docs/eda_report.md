# Reporte EDA sin instalar dependencias locales

Este proyecto permite generar el reporte HTML de YData Profiling dentro de Docker. Asi no necesitas instalar `ydata-profiling`, `pandas`, `sqlalchemy` ni drivers de Postgres directamente en Windows.

## Requisitos

- Docker Desktop corriendo.
- El stack levantado.
- El DAG `kaggle_to_raw_etl` ejecutado al menos una vez, porque el EDA lee datos desde las tablas RAW.

## Flujo recomendado

Desde la raiz del proyecto:

```powershell
docker compose up -d --build
```

Entra a Airflow y ejecuta el DAG:

```text
http://localhost:8080
DAG: kaggle_to_raw_etl
```

Luego genera el reporte:

```powershell
docker compose run --rm eda-report
```

El archivo queda en:

```text
eda/reports/raw_ydata_profile.html
```

Puedes abrir ese HTML con doble clic desde el explorador.

## Limitar el analisis

Para analizar menos filas:

```powershell
docker compose run --rm -e EDA_SAMPLE_ROWS=100000 eda-report
```

Para analizar solo ecommerce:

```powershell
docker compose run --rm -e EDA_SOURCE=ecommerce eda-report
```

Para analizar solo online retail:

```powershell
docker compose run --rm -e EDA_SOURCE=online_retail eda-report
```

## Que muestra el EDA

El reporte incluye informacion de perfilamiento como:

- Datos faltantes y nulos.
- Tipos inferidos por columna.
- Distribuciones y frecuencias.
- Valores unicos y cardinalidad.
- Posibles problemas de estandarizacion.
- Columnas auxiliares `profile_*` con banderas de calidad.

## Que consulta el EDA

El script `eda/eda_ydata_profile.py` consulta estas tablas en la base `pi_data`:

```text
raw.ecommerce_data_rows
raw.online_retail_rows
```

Dentro de Docker se conecta a `postgres-data:5432`. Desde tu maquina esa misma base esta publicada como `localhost:5433`.

## Si falla

Si el reporte dice que no hay filas RAW, primero ejecuta el DAG `kaggle_to_raw_etl` en Airflow.

Si el contenedor no encuentra YData Profiling, reconstruye la imagen:

```powershell
docker compose build --no-cache
```
