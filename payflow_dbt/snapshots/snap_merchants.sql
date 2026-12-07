{% snapshot snap_merchants %}

{{
    config(
      target_database='PAYFLOW_DW',
      target_schema='SNAPSHOTS',
      unique_key='merchant_id',
      strategy='check',
      check_cols=['risk_tier', 'mdr_fee_pct']
    )
}}

SELECT
    merchant_id,
    merchant_name,
    merchant_category,
    city,
    state,
    risk_tier,
    mdr_fee_pct,
    updated_at
FROM {{ source('raw_events', 'raw_merchants') }}

{% endsnapshot %}