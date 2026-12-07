SELECT
    transaction_id,
    settlement_status,
    utr_number
FROM {{ ref('fact_transactions') }}
WHERE settlement_status = 'SETTLED'
  AND utr_number IS NULL