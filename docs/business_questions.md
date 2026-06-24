# Preguntas de negocio

Este documento contiene consultas SQL para responder las preguntas de negocio usando el repositorio analitico construido en el esquema `mart`.

Puedes ejecutarlas contra la base:

```text
host: localhost
port: 5433
database: pi_data
schema: mart
```

## 1. Evolucion mensual de ventas netas

Pregunta: cual fue la evolucion mensual de las ventas netas, descontando devoluciones, durante el periodo cubierto por los datos?

```sql
SELECT
    d.year,
    d.month,
    SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) AS gross_sales_revenue,
    ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END)) AS return_revenue,
    SUM(ft.gross_revenue) AS net_revenue,
    COUNT(*) AS transactions
FROM mart.fact_transactions ft
JOIN mart.dim_date d ON d.date_key = ft.date_key
GROUP BY d.year, d.month
ORDER BY d.year, d.month;
```

## 2. Categorias con mayor revenue bruto y mayor proporcion de devoluciones

```sql
SELECT
    p.category,
    SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) AS gross_sales_revenue,
    ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END)) AS return_revenue,
    SUM(ft.gross_revenue) AS net_revenue,
    ROUND(
        ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END))
        / NULLIF(SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END), 0),
        4
    ) AS return_revenue_rate
FROM mart.fact_transactions ft
JOIN mart.dim_product p ON p.product_key = ft.product_key
GROUP BY p.category
ORDER BY gross_sales_revenue DESC;
```

Para ordenar por proporcion de devoluciones:

```sql
SELECT
    p.category,
    SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) AS gross_sales_revenue,
    ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END)) AS return_revenue,
    ROUND(
        ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END))
        / NULLIF(SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END), 0),
        4
    ) AS return_revenue_rate
FROM mart.fact_transactions ft
JOIN mart.dim_product p ON p.product_key = ft.product_key
GROUP BY p.category
HAVING SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) > 0
ORDER BY return_revenue_rate DESC;
```

## 3. Top 10 productos por revenue neto

```sql
SELECT
    p.product_code,
    p.product_name,
    p.category,
    SUM(ft.gross_revenue) AS net_revenue,
    COUNT(*) AS transactions
FROM mart.fact_transactions ft
JOIN mart.dim_product p ON p.product_key = ft.product_key
GROUP BY p.product_code, p.product_name, p.category
ORDER BY net_revenue DESC
LIMIT 10;
```

## 4. Top 10 productos con mayor tasa de devolucion

```sql
SELECT
    p.product_code,
    p.product_name,
    p.category,
    SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.quantity ELSE 0 END) AS sold_units,
    ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.quantity ELSE 0 END)) AS returned_units,
    ROUND(
        ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.quantity ELSE 0 END))::numeric
        / NULLIF(SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.quantity ELSE 0 END), 0),
        4
    ) AS return_unit_rate
FROM mart.fact_transactions ft
JOIN mart.dim_product p ON p.product_key = ft.product_key
GROUP BY p.product_code, p.product_name, p.category
HAVING SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.quantity ELSE 0 END) > 0
ORDER BY return_unit_rate DESC, returned_units DESC
LIMIT 10;
```

## 5. Paises con mas transacciones y ticket promedio

```sql
SELECT
    c.country_name,
    COUNT(*) AS transactions,
    SUM(ft.gross_revenue) AS net_revenue,
    ROUND(SUM(ft.gross_revenue) / NULLIF(COUNT(*), 0), 2) AS avg_ticket
FROM mart.fact_transactions ft
JOIN mart.dim_country c ON c.country_key = ft.country_key
GROUP BY c.country_name
ORDER BY transactions DESC;
```

## 6. Clientes identificados vs transacciones sin customer ID

El pipeline conserva transacciones sin cliente con `customer_id = -1`.

```sql
SELECT
    CASE
        WHEN dc.customer_id = -1 THEN 'without_customer_id'
        ELSE 'identified_customer'
    END AS customer_group,
    COUNT(*) AS transactions,
    COUNT(DISTINCT dc.customer_id) AS customers,
    SUM(ft.gross_revenue) AS net_revenue,
    ROUND(SUM(ft.gross_revenue) / NULLIF(COUNT(*), 0), 2) AS avg_ticket,
    ROUND(AVG(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN 1 ELSE 0 END), 4) AS return_transaction_rate
FROM mart.fact_transactions ft
JOIN mart.dim_customer dc ON dc.customer_key = ft.customer_key
GROUP BY customer_group
ORDER BY customer_group;
```

## 7. Productos sin descripcion consistente y total de codigos unicos

Productos con mas de una descripcion normalizada en staging:

```sql
WITH descriptions AS (
    SELECT
        UPPER(REPLACE(stock_code, ' ', '')) AS product_code,
        INITCAP(LOWER(TRIM(description))) AS normalized_description
    FROM staging.ecommerce_transactions_clean
    WHERE stock_code IS NOT NULL AND TRIM(stock_code) <> '' AND description IS NOT NULL
    UNION ALL
    SELECT
        UPPER(REPLACE(stock_code, ' ', '')) AS product_code,
        INITCAP(LOWER(TRIM(description))) AS normalized_description
    FROM staging.online_retail_transactions_clean
    WHERE stock_code IS NOT NULL AND TRIM(stock_code) <> '' AND description IS NOT NULL
)
SELECT
    product_code,
    COUNT(DISTINCT normalized_description) AS distinct_descriptions,
    STRING_AGG(DISTINCT normalized_description, ' | ' ORDER BY normalized_description) AS descriptions
FROM descriptions
GROUP BY product_code
HAVING COUNT(DISTINCT normalized_description) > 1
ORDER BY distinct_descriptions DESC, product_code;
```

Total de codigos unicos de producto:

```sql
SELECT COUNT(DISTINCT product_code) AS unique_product_codes
FROM mart.dim_product;
```

## 8. Recomendacion para el equipo de producto

Usa esta consulta para obtener productos con alto revenue bruto y alto impacto por devoluciones. La primera fila es el mejor candidato para una recomendacion concreta.

```sql
SELECT
    p.product_code,
    p.product_name,
    p.category,
    SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) AS gross_sales_revenue,
    ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END)) AS return_revenue,
    SUM(ft.gross_revenue) AS net_revenue,
    ROUND(
        ABS(SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END))
        / NULLIF(SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END), 0),
        4
    ) AS return_revenue_rate,
    COUNT(*) AS transactions
FROM mart.fact_transactions ft
JOIN mart.dim_product p ON p.product_key = ft.product_key
GROUP BY p.product_code, p.product_name, p.category
HAVING SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) > 0
ORDER BY return_revenue DESC, return_revenue_rate DESC
LIMIT 10;
```



