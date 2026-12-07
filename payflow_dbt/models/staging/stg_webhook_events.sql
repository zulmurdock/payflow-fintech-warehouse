WITH parsed_json AS (
    SELECT
        event_id,
        batch_tag,
        ingested_at,
        raw_payload:transaction_id::VARCHAR(64)                     AS transaction_id,
        raw_payload:event_type::VARCHAR(40)                         AS event_type,
        TRY_TO_TIMESTAMP_NTZ(raw_payload:event_timestamp::VARCHAR)  AS event_timestamp,
        raw_payload:user_id::VARCHAR(32)                            AS user_id,
        raw_payload:merchant:merchant_id::VARCHAR(32)               AS merchant_id,
        raw_payload:merchant:terminal_id::VARCHAR(32)               AS terminal_id,
        raw_payload:payment_instrument:rail::VARCHAR(32)            AS payment_rail,
        raw_payload:payment_instrument:provider::VARCHAR(40)        AS payment_provider,
        raw_payload:payment_instrument:currency::VARCHAR(8)         AS currency,
        raw_payload:payment_instrument:gross_amount::NUMBER(12,2)   AS gross_amount,
        raw_payload:payment_instrument:gateway_fee::NUMBER(10,2)    AS gateway_fee,
        raw_payload:device_context:device_id::VARCHAR(32)           AS device_id,
        raw_payload:device_context:os::VARCHAR(32)                  AS device_os,
        raw_payload:device_context:ip_city::VARCHAR(60)             AS ip_city,
        raw_payload:device_context:ip_country::VARCHAR(8)           AS ip_country,
        raw_payload:device_context:is_vpn::BOOLEAN                  AS is_vpn,
        raw_payload:settlement:status::VARCHAR(24)                  AS settlement_status,
        raw_payload:settlement:utr_number::VARCHAR(32)              AS utr_number,
        TRY_TO_TIMESTAMP_NTZ(raw_payload:settlement:settled_at::VARCHAR) AS settled_at
    FROM {{ source('raw_events', 'raw_webhook_events') }}
)

SELECT *
FROM parsed_json
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY transaction_id
    ORDER BY event_timestamp DESC, ingested_at DESC
) = 1