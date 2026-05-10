WITH source AS (
    SELECT * FROM {{ source('raw', 'raw_customers') }}
)

SELECT
    USER_ID                             AS user_id,
    USERNAME                            AS username,
    EMAIL                               AS email,
    CITY                                AS city,
    RECENCY_DAYS                        AS recency_days,
    FREQUENCY                           AS frequency,
    MONETARY                            AS monetary,
    R_SCORE                             AS r_score,
    F_SCORE                             AS f_score,
    M_SCORE                             AS m_score,
    RFM_SCORE                           AS rfm_score,
    CUSTOMER_SEGMENT                    AS customer_segment,
    GOLD_TIMESTAMP                      AS gold_timestamp
FROM source