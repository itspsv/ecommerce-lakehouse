WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_revenue') }}
)

SELECT
    ORDER_YEAR                          AS order_year,
    ORDER_MONTH                         AS order_month,
    ORDER_DAY                           AS order_day,
    TOTAL_REVENUE                       AS total_revenue,
    TOTAL_ORDERS                        AS total_orders,
    AVG_ORDER_VALUE                     AS avg_order_value,
    UNIQUE_CUSTOMERS                    AS unique_customers,
    GOLD_TIMESTAMP                      AS gold_timestamp
FROM source