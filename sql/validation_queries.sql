-- 1. Revenue bruto, devoluciones y neto por producto y dia
SELECT
    d.full_date,
    p.product_code,
    p.product_name,
    p.category,
    f.gross_sales_revenue,
    f.return_revenue,
    f.net_revenue
FROM mart.fact_product_daily f
JOIN mart.dim_product p ON p.product_key = f.product_key
JOIN mart.dim_date d ON d.date_key = f.date_key
ORDER BY d.full_date, p.product_code;

-- 2. Top productos por revenue neto
SELECT
    p.product_code,
    p.product_name,
    p.category,
    SUM(f.net_revenue) AS net_revenue
FROM mart.fact_product_daily f
JOIN mart.dim_product p ON p.product_key = f.product_key
GROUP BY p.product_code, p.product_name, p.category
ORDER BY net_revenue DESC
LIMIT 20;

-- 3. Ventas vs devoluciones por periodo mensual
SELECT
    d.year,
    d.month,
    SUM(CASE WHEN ft.transaction_type = 'SALE' THEN ft.gross_revenue ELSE 0 END) AS sales_revenue,
    SUM(CASE WHEN ft.transaction_type = 'RETURN_OR_ADJUSTMENT' THEN ft.gross_revenue ELSE 0 END) AS return_revenue,
    SUM(ft.gross_revenue) AS net_revenue
FROM mart.fact_transactions ft
JOIN mart.dim_date d ON d.date_key = ft.date_key
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- 4. Calidad: rechazos por motivo y fuente
SELECT source_name, rejection_reason, COUNT(*) AS rejected_rows
FROM mart.rejected_transactions
GROUP BY source_name, rejection_reason
ORDER BY source_name, rejected_rows DESC;

-- 5. Consumo: ventas netas por categoria y pais
SELECT
    p.category,
    c.country_name,
    SUM(ft.gross_revenue) AS net_revenue,
    COUNT(*) AS transactions
FROM mart.fact_transactions ft
JOIN mart.dim_product p ON p.product_key = ft.product_key
JOIN mart.dim_country c ON c.country_key = ft.country_key
GROUP BY p.category, c.country_name
ORDER BY net_revenue DESC;
