# Decisiones Tecnicas

## Modelo

El repositorio queda en tres capas:

- `raw`: una tabla por fuente, con la fila original en `payload JSONB`.
- `staging`: una tabla limpia y tipada por fuente.
- `mart`: modelo estrella unificado para consumo.

El mart contiene `dim_product`, `dim_customer`, `dim_country`, `dim_date`, `fact_transactions`, `fact_product_daily` y `rejected_transactions`.

## Reglas De Negocio

- Cantidad `<= 0`: se conserva como `RETURN_OR_ADJUSTMENT`, no como venta.
- Precio unitario `<= 0` en ventas: se rechaza en `mart.rejected_transactions`.
- Fechas: se cargan como UTC en el proceso analitico.
- Producto: `stock_code` se normaliza con mayusculas y sin espacios.
- Revenue bruto: `quantity * unit_price`.
- Revenue neto diario: suma de ventas y devoluciones en `mart.fact_product_daily`.

## Casos Ambiguos

- Transacciones sin cliente: se incluyen con `customer_id = -1` y etiqueta `Unknown Customer`, para no perder ventas anonimas.
- Nombre canonico de producto: se toma el nombre mas frecuente por codigo, normalizado con `INITCAP(LOWER(description))`; si existe catalogo, el catalogo tiene prioridad.
- Duplicados entre fuentes: se detectan por factura, producto, fecha diaria, cantidad, precio y cliente. Si hay duplicado, se prioriza `ecommerce`; el resto se registra como `duplicate_cross_source`.

## Catalogo De Productos

El pipeline soporta dos estrategias:

- `PRODUCT_CATALOG_MODE=api`: consume `http://product-api:8000/products`.
- `PRODUCT_CATALOG_MODE=static`: usa `pipelines/resources/product_catalog.csv`.

Si la API falla, el pipeline cae automaticamente al CSV estatico.

## Idempotencia

- RAW usa indices unicos por fuente/archivo/hoja/fila y `ON CONFLICT`.
- Staging usa `raw_id` como clave primaria y `ON CONFLICT`.
- Mart se reconstruye desde staging con `TRUNCATE ... RESTART IDENTITY`, por lo que dos ejecuciones con los mismos datos producen el mismo resultado analitico.

## Diagrama

Puedes representar el modelo en dbdiagram.io con:

```dbml
Table mart.dim_product {
  product_key bigint [pk]
  product_code text [unique]
  product_name text
  category text
}

Table mart.dim_customer {
  customer_key bigint [pk]
  customer_id bigint [unique]
}

Table mart.dim_country {
  country_key bigint [pk]
  country_name text [unique]
}

Table mart.dim_date {
  date_key int [pk]
  full_date date [unique]
}

Table mart.fact_transactions {
  transaction_key bigint [pk]
  product_key bigint
  customer_key bigint
  country_key bigint
  date_key int
  gross_revenue numeric
  transaction_type text
}

Ref: mart.fact_transactions.product_key > mart.dim_product.product_key
Ref: mart.fact_transactions.customer_key > mart.dim_customer.customer_key
Ref: mart.fact_transactions.country_key > mart.dim_country.country_key
Ref: mart.fact_transactions.date_key > mart.dim_date.date_key
```
