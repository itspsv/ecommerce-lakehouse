WITH staging AS (
    SELECT * FROM {{ ref('stg_products') }}
)

SELECT
    product_id,
    title,
    category,
    total_quantity_sold,
    ROUND(total_revenue, 2)             AS total_revenue,
    order_count,
    ROUND(avg_price, 2)                 AS avg_price,
    ROUND(total_revenue /
        NULLIF(total_quantity_sold, 0), 2) AS revenue_per_unit,
    RANK() OVER (
        ORDER BY total_revenue DESC
    )                                   AS revenue_rank,
    RANK() OVER (
        PARTITION BY category
        ORDER BY total_revenue DESC
    )                                   AS category_rank,
    gold_timestamp
FROM staging