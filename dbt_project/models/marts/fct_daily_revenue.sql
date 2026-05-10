WITH staging AS (
    SELECT * FROM {{ ref('stg_revenue') }}
)

SELECT
    order_year,
    order_month,
    order_day,
    CAST(order_year || '-' ||
        LPAD(CAST(order_month AS VARCHAR), 2, '0') || '-' ||
        LPAD(CAST(order_day AS VARCHAR), 2, '0') AS DATE)   AS order_date,
    total_revenue,
    total_orders,
    avg_order_value,
    unique_customers,
    ROUND(total_revenue / NULLIF(total_orders, 0), 2)       AS revenue_per_order,
    gold_timestamp
FROM staging
ORDER BY order_year, order_month, order_day