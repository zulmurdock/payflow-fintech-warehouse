USE ROLE ACCOUNTADMIN;
USE WAREHOUSE ANALYTICS_WH;
USE DATABASE PAYFLOW_DW;
USE SCHEMA RAW_EVENTS;

-- 1. CDC Audit Log Table populated by the Snowflake Task
CREATE OR REPLACE TABLE CDC_INGESTION_AUDIT_LOG (
    audit_id          NUMBER AUTOINCREMENT START 1 INCREMENT 1,
    processed_at      TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    batch_tag         VARCHAR(20),
    events_consumed   NUMBER,
    unique_txns_seen  NUMBER,
    total_gross_inr   NUMBER(14,2)
);

-- 2. Automated Snowflake Task (only spins up compute when Stream has new CDC rows!)
CREATE OR REPLACE TASK TSK_CONSUME_WEBHOOK_STREAM
    WAREHOUSE = ANALYTICS_WH
    SCHEDULE = '60 MINUTE'
    WHEN SYSTEM$STREAM_HAS_DATA('PAYFLOW_DW.RAW_EVENTS.STR_RAW_WEBHOOK_EVENTS')
AS
INSERT INTO PAYFLOW_DW.RAW_EVENTS.CDC_INGESTION_AUDIT_LOG (
    batch_tag, events_consumed, unique_txns_seen, total_gross_inr
)
SELECT
    batch_tag,
    COUNT(*)                                                AS events_consumed,
    COUNT(DISTINCT raw_payload:transaction_id::VARCHAR)     AS unique_txns_seen,
    SUM(raw_payload:payment_instrument:gross_amount::FLOAT) AS total_gross_inr
FROM PAYFLOW_DW.RAW_EVENTS.STR_RAW_WEBHOOK_EVENTS
WHERE METADATA$ACTION = 'INSERT'
GROUP BY batch_tag;

-- 3. Manually trigger the Task once now to consume the 2,807 queued CDC events
EXECUTE TASK TSK_CONSUME_WEBHOOK_STREAM;

-- Wait ~5 seconds, then verify the Audit Log & confirm the Stream is now empty (0 rows)!
SELECT * FROM CDC_INGESTION_AUDIT_LOG ORDER BY batch_tag;
SELECT COUNT(*) AS remaining_unconsumed_stream_rows FROM STR_RAW_WEBHOOK_EVENTS;