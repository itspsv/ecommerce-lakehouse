WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_products') }}
)

SELECT
    PRODUCT_ID                          AS product_id,
    TITLE                               AS title,
    CATEGORY                            AS category,
    TOTAL_QUANTITY_SOLD                 AS total_quantity_sold,
    TOTAL_REVENUE                       AS total_revenue,
    ORDER_COUNT                         AS order_count,
    AVG_PRICE                           AS avg_price,
    GOLD_TIMESTAMP                      AS gold_timestamp
FROM source