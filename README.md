

# PayFlow FinTech Payment Gateway & Fraud CDC Warehouse (`PAYFLOW_DW`)

[![Snowflake](https://img.shields.io/badge/Snowflake-VARIANT_%26_Streams-29B5E8?style=for-the-badge&logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![dbt Core](https://img.shields.io/badge/dbt_Core-1.13_Incremental_%26_SCD2-FF694B?style=for-the-badge&logo=dbt&logoColor=white)](https://www.getdbt.com/)
[![Python](https://img.shields.io/badge/Python-JSON_Batch_CDC-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org/)
[![GitHub Actions](https://img.shields.io/badge/GitHub_Actions-CI%2FCD_Tested-2088FF?style=for-the-badge&logo=githubactions&logoColor=white)](https://github.com/features/actions)
[![Live Architecture Explorer](https://img.shields.io/badge/Live_Demo-Fraud_%26_CDC_Visualizer-4F46E5?style=for-the-badge&logo=githubpages&logoColor=white)](https://REDACTED_USERk.github.io/payflow-fintech-warehouse/)
[![dbt CI/CD](https://img.shields.io/github/actions/workflow/status/REDACTED_USERk/payflow-fintech-warehouse/payflow_dbt_ci.yml?branch=main&style=for-the-badge&logo=githubactions&logoColor=white&label=dbt_CI%2FCD)](https://github.com/REDACTED_USERk/payflow-fintech-warehouse/actions)
[![Power BI](https://img.shields.io/badge/Power_BI-Executive_Light_Report-F2C811?style=for-the-badge&logo=powerbi&logoColor=black)](./powerbi/PayFlow_FinTech_Analytics.pdf)

An end-to-end **FinTech Payments, Settlement Reconciliation & Real-Time Fraud Detection Data Warehouse** built on **Snowflake** and **dbt Core**. Transforms **2,807 multi-batch nested JSON webhook events** across UPI, Credit Card, Debit Card, and NetBanking rails into **2,624 deduplicated, settled transactions** with **SCD Type 2 merchant risk/fee tracking** and **sliding-window fraud detection**.

---

### Architecture Highlights
* **Semi-Structured `VARIANT` Ingestion:** Python multi-batch generator streams nested JSON payloads into `PAYFLOW_DW.RAW_EVENTS.RAW_WEBHOOK_EVENTS` via `PARSE_JSON()`, parsed in `stg_webhook_events` using Snowflake path notation (`raw_payload:payment_instrument:gross_amount::NUMBER(12,2)`) and `QUALIFY ROW_NUMBER()` deduplication.
* **Native Snowflake CDC Streams & Tasks:** `STR_RAW_WEBHOOK_EVENTS` captures append-only batch arrivals (`METADATA$ACTION = 'INSERT'`), consumed on-demand by `TSK_CONSUME_WEBHOOK_STREAM` (`WHEN SYSTEM$STREAM_HAS_DATA(...)`) into `CDC_INGESTION_AUDIT_LOG`.
* **SCD Type 2 Dimension History (`dbt snapshot`):** `snap_merchants` tracks historical shifts in merchant `risk_tier` and `mdr_fee_pct` (`dbt_valid_from`, `dbt_valid_to`), ensuring point-in-time accurate MDR commission and net merchant settlement calculations.
* **Incremental `MERGE` Fact Table (`fact_transactions`):** Processes multi-day settlement updates (`AUTHORIZED` -> `SETTLED`) and post-settlement `CHARGEBACK` events via `incremental_strategy='merge'` on `unique_key='transaction_id'`.
* **Sliding-Window Fraud & Velocity Detection (`int_fraud_velocity`):** Uses `RANGE BETWEEN INTERVAL '1 HOUR' PRECEDING AND CURRENT ROW` and `LAG()` geo-velocity checks to flag rapid-fire bursts (`>= 5 txns/hr`) and impossible-travel IP jumps (`IN -> SG`).
* **Automated Data Quality & CI/CD:** Enforces 12 schema & singular tests—including `dbt_utils.expression_is_true` financial reconciliation (`net_merchant_settlement <= gross_amount`) and `assert_settled_txns_have_utr.sql`—via a two-stage GitHub Actions workflow.

---



https://github.com/user-attachments/assets/b1f0c713-d1f3-45dd-8b2e-7eeb6574b925

---

## Interactive Pipeline Architecture

[![Launch Interactive Architecture](https://img.shields.io/badge/Interactive_Architecture-Launch_Live_Flowchart-4f46e5?style=for-the-badge&logo=snowflake&logoColor=white)](https://zulmurdock.github.io/payflow-fintech-warehouse/architecture.html)

Explore all **6 warehouse waves** with live data-packet flow, speed controls, and clickable nodes linking directly to each Snowflake SQL, dbt, and Power BI source file.

--- 


## Power BI Executive Light Report (`PAYFLOW_DW.DBT_DEV`)

### Page 1 — Executive Settlement & Payment Rails
![Executive Settlement & Rails](./powerbi/screenshots/page1_executive_settlement.png)

### Page 2 — Fraud Velocity & Impossible Travel Radar
![Fraud Velocity & Travel Radar](./powerbi/screenshots/page2_fraud_velocity_radar.png)

### Page 3 — SCD Type 2 Merchant Risk & Fee Audit
![SCD2 Merchant Risk & Fee Audit](./powerbi/screenshots/page3_scd2_merchant_audit.png)
