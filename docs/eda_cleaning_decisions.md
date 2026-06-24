# Justificacion EDA para limpieza y transformacion

Este documento explica que decisiones de limpieza y transformacion se tomaron a partir del EDA realizado sobre las tablas RAW.

## Hallazgos principales del EDA

El EDA parte de las tablas:

- `raw.ecommerce_data_rows`
- `raw.online_retail_rows`

Cada fila RAW conserva el registro original en `payload JSONB`. Al expandir ese `payload`, se identificaron estos puntos:

- Las dos fuentes representan transacciones de retail, pero usan nombres de columnas distintos.
- Existen campos numericos cargados como texto.
- Hay valores vacios, `NaN` o no parseables.
- Las devoluciones y cancelaciones aparecen mezcladas con ventas normales.
- Algunas transacciones no tienen `CustomerID`.
- Las descripciones de producto pueden variar para un mismo codigo.
- Es necesario conservar trazabilidad hacia la fila original.

## Decisiones tomadas

### 1. Homologar nombres de columnas

Se unificaron columnas equivalentes para que ambas fuentes puedan transformarse al mismo modelo analitico.

Ejemplos:

- `InvoiceNo` / `Invoice` -> `invoice_no`
- `UnitPrice` / `Price` -> `unit_price`
- `CustomerID` / `Customer ID` -> `customer_id`

Justificacion: sin una estructura comun, no es posible integrar las fuentes en una sola tabla de hechos.

### 2. Convertir tipos de datos

Se convierten campos clave a tipos reales:

- `quantity` como entero.
- `unit_price` como numerico.
- `customer_id` como entero.
- `invoice_date` como timestamp.

Justificacion: las metricas de revenue, ticket promedio, devoluciones y evolucion mensual requieren operaciones numericas y temporales confiables.

### 3. Normalizar valores vacios o invalidos

Valores vacios, `NaN` o no parseables se convierten a `NULL`.

Justificacion: esto evita mezclar texto invalido con datos reales y permite aplicar reglas de calidad de forma explicita.

### 4. Separar ventas de devoluciones

Las transacciones con `quantity <= 0` o facturas canceladas se marcan como:

```text
RETURN_OR_ADJUSTMENT
```

Justificacion: DataMart necesita calcular ventas netas descontando devoluciones. Por eso las devoluciones no se eliminan; se conservan como eventos analiticos.

### 5. Rechazar ventas invalidas

Ventas con `unit_price <= 0`, fechas invalidas, producto faltante o precio faltante se registran en:

```text
mart.rejected_transactions
```

Justificacion: estas filas no son confiables para revenue, pero deben quedar auditables.

### 6. Conservar transacciones sin cliente

Las transacciones sin cliente se conservan con:

```text
customer_id = -1
customer_label = 'Unknown Customer'
```

Justificacion: eliminar esas filas reduciria ventas reales. Mantenerlas permite comparar comportamiento entre clientes identificados y compras anonimas.

### 7. Normalizar codigos y nombres de producto

El codigo de producto se normaliza con mayusculas y sin espacios. Para el nombre del producto, se prioriza el catalogo; si no existe, se usa la descripcion mas frecuente.

Justificacion: un mismo producto puede aparecer con variaciones de texto. La normalizacion reduce duplicados artificiales en dimensiones y metricas.

### 8. Mantener trazabilidad RAW -> STAGING -> MART

Las tablas staging conservan:

- `raw_id`
- `source_dataset`
- `source_file`
- `source_sheet`
- `source_row_number`

Justificacion: permite auditar de donde salio cada registro y diagnosticar problemas sin perder el dato original.

## Resultado

Con estas decisiones, el pipeline puede responder preguntas de negocio sobre:

- Ventas netas mensuales.
- Revenue bruto y devoluciones por categoria.
- Top productos por revenue y tasa de devolucion.
- Ticket promedio por pais.
- Diferencias entre clientes identificados y transacciones anonimas.
- Calidad de descripcion y codigos de producto.

