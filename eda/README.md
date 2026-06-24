# EDA RAW -> Staging

Este EDA parte de las tablas RAW separadas por fuente, expande la columna `payload` y genera un reporte HTML con YData Profiling.

El reporte permite revisar datos faltantes, nulos, tipos inferidos, distribuciones, cardinalidad y posibles problemas de estandarizacion. Ademas, el script agrega columnas `profile_*` con banderas de calidad.

## Ejecutar

Instala las dependencias si vas a correrlo desde tu maquina:

```powershell
pip install ydata-profiling sqlalchemy psycopg2-binary pandas
```

Con los contenedores levantados y `postgres-data` publicado en el puerto `5433`:

```powershell
py -3 eda/eda_ydata_profile.py
```

Opcionalmente puedes limitar el analisis:

```powershell
$env:EDA_SAMPLE_ROWS="100000"
$env:EDA_SOURCE="ecommerce"
py -3 eda/eda_ydata_profile.py

$env:EDA_SOURCE="online_retail"
py -3 eda/eda_ydata_profile.py
```

El resultado queda en:

```text
eda/reports/raw_ydata_profile.html
```

## Conclusiones Para Limpieza

Las fuentes son transacciones de retail con columnas equivalentes, pero algunos nombres cambian entre CSV y Excel:

- `InvoiceNo` / `Invoice`
- `UnitPrice` / `Price`
- `CustomerID` / `Customer ID`

Tablas RAW:

- `raw.ecommerce_data_rows`
- `raw.online_retail_rows`

Tablas staging:

- `staging.ecommerce_transactions_clean`
- `staging.online_retail_transactions_clean`

Reglas aplicadas en ambas tablas staging:

- Homologar nombres de columnas a un modelo unico.
- Convertir `Quantity`, `UnitPrice`, `CustomerID` e `InvoiceDate` a tipos reales.
- Convertir valores vacios, `NaN` o no parseables a `NULL`.
- Recortar espacios en campos de texto.
- Calcular `line_total = quantity * unit_price`.
- Marcar facturas canceladas cuando `invoice_no` empieza por `C` o `quantity < 0`.
- Guardar problemas de calidad en `data_quality_flags` sin eliminar la fila.

La capa `staging` queda limpia y tipada por fuente, pero conserva trazabilidad hacia RAW con `raw_id`, `source_dataset`, `source_file`, `source_sheet` y `source_row_number`.

La integracion de fuentes debe ocurrir despues, en `mart`, para construir dimensiones comunes y una tabla de hechos consolidada.
