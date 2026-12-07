import snowflake.connector
from generate_and_load_batches import (
    SF_CONFIG,
    build_batches,
    load_batch_to_snowflake,
    upsert_merchants_snapshot_state,
)

if __name__ == "__main__":
    batches = build_batches()
    conn = snowflake.connector.connect(**SF_CONFIG)
    try:
        # 1. Trigger SCD Type 2 changes on 2 merchants (risk_tier & mdr_fee_pct)
        upsert_merchants_snapshot_state(conn, stage=2)

        # 2. Load Day 2 (settlement updates + 3 velocity fraud rings + new traffic)
        load_batch_to_snowflake(conn, "batch_2", batches["batch_2"])

        # 3. Load Day 3 (chargebacks on fraud ring + new traffic)
        load_batch_to_snowflake(conn, "batch_3", batches["batch_3"])

        print("\n[READY] Batches 2 & 3 loaded! Run `dbt build` (WITHOUT --full-refresh) to execute incremental MERGE + SCD2 snapshot.")
    finally:
        conn.close()