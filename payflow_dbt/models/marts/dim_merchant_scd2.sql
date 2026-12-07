WITH ranked_snaps AS (
    SELECT
        dbt_scd_id                                       AS merchant_scd_key,
        merchant_id,
        merchant_name,
        merchant_category,
        city,
        state,
        risk_tier,
        mdr_fee_pct,
        dbt_valid_from,
        dbt_valid_to,
        ROW_NUMBER() OVER (
            PARTITION BY merchant_id
            ORDER BY dbt_valid_from ASC
        )                                                AS version_num
    FROM {{ ref('snap_merchants') }}
)

SELECT
    merchant_scd_key,
    merchant_id,
    merchant_name,
    merchant_category,
    city,
    state,
    risk_tier,
    mdr_fee_pct,
    CASE
        WHEN version_num = 1 THEN '1900-01-01'::TIMESTAMP
        ELSE dbt_valid_from
    END                                              AS valid_from,
    COALESCE(dbt_valid_to, '9999-12-31'::TIMESTAMP)  AS valid_to,
    IFF(dbt_valid_to IS NULL, TRUE, FALSE)           AS is_current_record
FROM ranked_snaps