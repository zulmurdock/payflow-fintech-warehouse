{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge',
        cluster_by=["DATE_TRUNC('DAY', event_timestamp)"]
    )
}}

WITH txns AS (
    SELECT * FROM {{ ref('int_fraud_velocity') }}
    {% if is_incremental() %}
    WHERE ingested_at >= (SELECT DATEADD('minute', -5, MAX(ingested_at)) FROM {{ this }})
    {% endif %}
),

merchants AS (
    SELECT * FROM {{ ref('dim_merchant_scd2') }}
)

SELECT
    t.transaction_id,
    t.event_id,
    t.batch_tag,
    t.event_timestamp,
    t.ingested_at,
    t.user_id,
    t.merchant_id,
    m.merchant_scd_key,
    m.risk_tier                                                AS merchant_risk_tier_at_txn,
    t.payment_rail,
    t.payment_provider,
    t.device_id,
    t.ip_city,
    t.ip_country,
    t.is_vpn,
    t.gross_amount,
    t.gateway_fee,
    ROUND(t.gross_amount * (m.mdr_fee_pct / 100.0), 2)         AS mdr_commission_fee,
    ROUND(
        t.gross_amount - t.gateway_fee - (t.gross_amount * (m.mdr_fee_pct / 100.0)),
        2
    )                                                          AS net_merchant_settlement,
    t.settlement_status,
    t.utr_number,
    t.settled_at,
    DATEDIFF('hour', t.event_timestamp, t.settled_at)          AS settlement_lag_hrs,
    t.user_txns_last_1h,
    t.user_spend_last_1h,
    t.is_impossible_travel,
    t.is_fraud_flagged
FROM txns t
LEFT JOIN merchants m
  ON t.merchant_id = m.merchant_id
 AND t.event_timestamp >= m.valid_from
 AND t.event_timestamp < m.valid_to