-- ============================================================================
-- PayFlow FinTech Warehouse (PAYFLOW_DW) - Initial Cloud DDL & CDC Stream
-- ============================================================================
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE ANALYTICS_WH;

CREATE DATABASE IF NOT EXISTS PAYFLOW_DW;
USE DATABASE PAYFLOW_DW;

CREATE SCHEMA IF NOT EXISTS RAW_EVENTS;
CREATE SCHEMA IF NOT EXISTS SNAPSHOTS;
CREATE SCHEMA IF NOT EXISTS DBT_DEV;
CREATE SCHEMA IF NOT EXISTS DBT_CI;

USE SCHEMA RAW_EVENTS;

-- 1. Semi-Structured JSON Webhook Table (VARIANT column)
CREATE OR REPLACE TABLE RAW_WEBHOOK_EVENTS (
    event_id          VARCHAR(64)   NOT NULL,
    batch_tag         VARCHAR(20)   NOT NULL,
    ingested_at       TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    raw_payload       VARIANT       NOT NULL
);

-- 2. Merchant Dimension Source Table (for SCD Type 2 dbt snapshots)
CREATE OR REPLACE TABLE RAW_MERCHANTS (
    merchant_id       VARCHAR(32)   NOT NULL,
    merchant_name     VARCHAR(120)  NOT NULL,
    merchant_category VARCHAR(60)   NOT NULL,
    city              VARCHAR(60)   NOT NULL,
    state             VARCHAR(40)   NOT NULL,
    risk_tier         VARCHAR(20)   NOT NULL, -- LOW, MEDIUM, HIGH
    mdr_fee_pct       NUMBER(5,3)   NOT NULL, -- Merchant Discount Rate %
    updated_at        TIMESTAMP_NTZ NOT NULL
);

-- 3. Native Snowflake CDC Stream on RAW_WEBHOOK_EVENTS
CREATE OR REPLACE STREAM STR_RAW_WEBHOOK_EVENTS
    ON TABLE RAW_WEBHOOK_EVENTS
    APPEND_ONLY = TRUE;

-- Verify objects
SHOW TABLES IN SCHEMA PAYFLOW_DW.RAW_EVENTS;
SHOW STREAMS IN SCHEMA PAYFLOW_DW.RAW_EVENTS;