WITH staging AS (
    SELECT * FROM {{ ref('stg_customers') }}
)

SELECT
    user_id,
    username,
    email,
    city,
    recency_days,
    frequency,
    ROUND(monetary, 2)                  AS total_spent,
    r_score,
    f_score,
    m_score,
    rfm_score,
    customer_segment,
    CASE
        WHEN monetary > 500  THEN 'High Value'
        WHEN monetary > 200  THEN 'Mid Value'
        ELSE 'Low Value'
    END                                 AS value_tier,
    gold_timestamp
FROM staging