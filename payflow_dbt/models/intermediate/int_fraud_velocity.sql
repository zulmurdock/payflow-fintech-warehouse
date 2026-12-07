WITH base AS (
    SELECT * FROM {{ ref('stg_webhook_events') }}
),

windowed AS (
    SELECT
        *,
        COUNT(*) OVER (
            PARTITION BY user_id
            ORDER BY event_timestamp
            RANGE BETWEEN INTERVAL '1 HOUR' PRECEDING AND CURRENT ROW
        ) AS user_txns_last_1h,

        SUM(gross_amount) OVER (
            PARTITION BY user_id
            ORDER BY event_timestamp
            RANGE BETWEEN INTERVAL '1 HOUR' PRECEDING AND CURRENT ROW
        ) AS user_spend_last_1h,

        LAG(ip_country) OVER (PARTITION BY user_id ORDER BY event_timestamp)      AS prev_ip_country,
        LAG(event_timestamp) OVER (PARTITION BY user_id ORDER BY event_timestamp) AS prev_event_ts
    FROM base
)

SELECT
    *,
    DATEDIFF('minute', prev_event_ts, event_timestamp) AS mins_since_prev_txn,
    CASE
        WHEN prev_ip_country IS NOT NULL
         AND prev_ip_country <> ip_country
         AND DATEDIFF('minute', prev_event_ts, event_timestamp) <= 60
        THEN TRUE ELSE FALSE
    END AS is_impossible_travel,
    CASE
        WHEN user_txns_last_1h >= 5
          OR (prev_ip_country IS NOT NULL AND prev_ip_country <> ip_country AND DATEDIFF('minute', prev_event_ts, event_timestamp) <= 60)
          OR settlement_status = 'CHARGEBACK'
        THEN TRUE ELSE FALSE
    END AS is_fraud_flagged
FROM windowed