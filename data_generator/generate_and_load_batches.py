import os
import json
import uuid
import random
from datetime import datetime, timedelta
import snowflake.connector

# ---------------------------------------------------------------------------
# Configuration (reads from environment or fallback to local dev credentials)
# ---------------------------------------------------------------------------
SF_CONFIG = {
    "account": os.getenv("SNOWFLAKE_ACCOUNT", "REDACTED_ACCOUNT"),
    "user": os.getenv("SNOWFLAKE_USER", "REDACTED_USER"),
    "password": os.getenv("SNOWFLAKE_PASSWORD", "Zulnoonattar@14"),
    "role": "ACCOUNTADMIN",
    "warehouse": "ANALYTICS_WH",
    "database": "PAYFLOW_DW",
    "schema": "RAW_EVENTS",
}

random.seed(42)

MERCHANTS = [
    ("MCH_1001", "ZestMart Quick Grocery", "Quick Commerce", "Bengaluru", "Karnataka", "LOW", 1.200),
    ("MCH_1002", "Veloce Electronics", "Electronics", "Mumbai", "Maharashtra", "MEDIUM", 1.850),
    ("MCH_1003", "AeroFly Travel & Stays", "Travel", "Hyderabad", "Telangana", "MEDIUM", 2.100),
    ("MCH_1004", "NovaGaming TopUps", "Digital Gaming", "Pune", "Maharashtra", "HIGH", 2.950),
    ("MCH_1005", "MedPlus Care Pharmacy", "Healthcare", "Chennai", "Tamil Nadu", "LOW", 1.100),
    ("MCH_1006", "UrbanStyle Fashion", "Apparel", "Delhi", "Delhi", "LOW", 1.500),
    ("MCH_1007", "CryptoVault Exchange", "FinTech", "Bengaluru", "Karnataka", "HIGH", 3.250),
    ("MCH_1008", "SpiceRoute Cloud Kitchen", "Food Delivery", "Hubballi", "Karnataka", "LOW", 1.400),
]

RAILS = [
    ("UPI", ["GPay", "PhonePe", "Paytm", "BHIM"], 0.58),
    ("CREDIT_CARD", ["Visa", "Mastercard", "RuPay"], 0.24),
    ("DEBIT_CARD", ["Visa", "RuPay", "Mastercard"], 0.12),
    ("NETBANKING", ["HDFC", "ICICI", "SBI", "Axis"], 0.06),
]

CITIES = [
    ("Bengaluru", "IN"), ("Mumbai", "IN"), ("Hyderabad", "IN"),
    ("Pune", "IN"), ("Delhi", "IN"), ("Chennai", "IN"), ("Hubballi", "IN")
]

USERS = [f"USR_{i:04d}" for i in range(1, 451)]


def pick_rail():
    r = random.random()
    cum = 0.0
    for rail, providers, weight in RAILS:
        cum += weight
        if r <= cum:
            return rail, random.choice(providers)
    return "UPI", "GPay"


def generate_transaction_event(txn_id, user_id, merchant_id, event_ts, status,
                               is_fraud_sim=False, force_country=None, force_amount=None):
    rail, provider = pick_rail()
    amount = force_amount if force_amount else round(random.uniform(120.0, 18500.0), 2)
    city, default_country = random.choice(CITIES)
    ip_country = force_country if force_country else default_country

    # Nested webhook payload stored inside Snowflake VARIANT
    payload = {
        "transaction_id": txn_id,
        "event_type": f"payment.{status.lower()}",
        "event_timestamp": event_ts.strftime("%Y-%m-%d %H:%M:%S"),
        "user_id": user_id,
        "merchant": {
            "merchant_id": merchant_id,
            "terminal_id": f"TRM_{random.randint(10, 99)}"
        },
        "payment_instrument": {
            "rail": rail,
            "provider": provider,
            "currency": "INR",
            "gross_amount": amount,
            "gateway_fee": round(amount * 0.004, 2)
        },
        "device_context": {
            "device_id": f"DEV_{hash(user_id) % 900 + 100}",
            "os": random.choice(["Android 15", "iOS 19", "Windows 11"]),
            "ip_city": city,
            "ip_country": ip_country,
            "is_vpn": True if (is_fraud_sim and random.random() > 0.3) else False
        },
        "settlement": {
            "status": status,
            "utr_number": f"UTR{random.randint(100000000000, 999999999999)}" if status == "SETTLED" else None,
            "settled_at": (event_ts + timedelta(hours=random.randint(4, 36))).strftime("%Y-%m-%d %H:%M:%S")
                          if status == "SETTLED" else None
        }
    }
    return {
        "event_id": f"EVT_{uuid.uuid4().hex[:16].upper()}",
        "raw_payload": json.dumps(payload)
    }


def build_batches():
    base_ts = datetime(2026, 12, 1, 8, 0, 0)
    batch1, batch2, batch3 = [], [], []
    pending_for_batch2 = []

    # --- BATCH 1 (Day 1: 1,200 baseline transactions) ---
    for i in range(1, 1201):
        txn_id = f"TXN_{i:06d}"
        user_id = random.choice(USERS)
        mch = random.choice(MERCHANTS)[0]
        ts = base_ts + timedelta(minutes=random.randint(0, 1439))
        status = random.choices(["SETTLED", "AUTHORIZED", "FAILED"], weights=[0.72, 0.18, 0.10])[0]
        batch1.append(generate_transaction_event(txn_id, user_id, mch, ts, status))
        if status == "AUTHORIZED":
            pending_for_batch2.append((txn_id, user_id, mch, ts))

    # --- BATCH 2 (Day 2: 800 new txns + settlement updates for Day 1 AUTHORIZED + Velocity Fraud Ring) ---
    # 1) Settle 85% of Day 1 AUTHORIZED transactions (tests incremental MERGE upserts!)
    for txn_id, user_id, mch, orig_ts in pending_for_batch2:
        if random.random() < 0.85:
            settle_ts = orig_ts + timedelta(hours=18)
            batch2.append(generate_transaction_event(txn_id, user_id, mch, settle_ts, "SETTLED"))

    # 2) Inject 3 velocity fraud bursts (8 rapid transactions within 25 minutes per compromised user)
    for fraud_user in ["USR_0042", "USR_0199", "USR_0311"]:
        burst_start = base_ts + timedelta(days=1, hours=14, minutes=10)
        for b in range(8):
            txn_id = f"TXN_FRD_{fraud_user}_{b}"
            ts = burst_start + timedelta(minutes=b * 3)
            country = "SG" if b >= 5 else "IN"  # Impossible travel jump mid-burst
            batch2.append(generate_transaction_event(
                txn_id, fraud_user, "MCH_1004", ts, "SETTLED",
                is_fraud_sim=True, force_country=country, force_amount=9499.00
            ))

    # 3) Normal Day 2 traffic
    for i in range(1201, 2001):
        txn_id = f"TXN_{i:06d}"
        user_id = random.choice(USERS)
        mch = random.choice(MERCHANTS)[0]
        ts = base_ts + timedelta(days=1, minutes=random.randint(0, 1439))
        status = random.choices(["SETTLED", "FAILED", "REFUNDED"], weights=[0.84, 0.11, 0.05])[0]
        batch2.append(generate_transaction_event(txn_id, user_id, mch, ts, status))

    # --- BATCH 3 (Day 3: 600 new txns + Chargebacks on fraud ring) ---
    for fraud_user in ["USR_0042", "USR_0199"]:
        for b in range(4):
            txn_id = f"TXN_FRD_{fraud_user}_{b}"
            ts = base_ts + timedelta(days=2, hours=11, minutes=b * 5)
            batch3.append(generate_transaction_event(
                txn_id, fraud_user, "MCH_1004", ts, "CHARGEBACK",
                is_fraud_sim=True, force_country="SG", force_amount=9499.00
            ))

    for i in range(2001, 2601):
        txn_id = f"TXN_{i:06d}"
        user_id = random.choice(USERS)
        mch = random.choice(MERCHANTS)[0]
        ts = base_ts + timedelta(days=2, minutes=random.randint(0, 1439))
        status = random.choices(["SETTLED", "FAILED", "REFUNDED"], weights=[0.86, 0.10, 0.04])[0]
        batch3.append(generate_transaction_event(txn_id, user_id, mch, ts, status))

    return {"batch_1": batch1, "batch_2": batch2, "batch_3": batch3}


def load_batch_to_snowflake(conn, batch_name, events):
    cur = conn.cursor()
    try:
        sql = """
            INSERT INTO PAYFLOW_DW.RAW_EVENTS.RAW_WEBHOOK_EVENTS (event_id, batch_tag, raw_payload)
            SELECT column1, column2, PARSE_JSON(column3)
            FROM VALUES (%s, %s, %s)
        """
        rows = [(e["event_id"], batch_name, e["raw_payload"]) for e in events]
        cur.executemany(sql, rows)
        print(f"[OK] Loaded {len(rows):,} JSON events into RAW_WEBHOOK_EVENTS ({batch_name})")
    finally:
        cur.close()


def upsert_merchants_snapshot_state(conn, stage=1):
    cur = conn.cursor()
    try:
        cur.execute("TRUNCATE TABLE PAYFLOW_DW.RAW_EVENTS.RAW_MERCHANTS")
        ts = datetime(2026, 12, 1, 0, 0, 0) if stage == 1 else datetime(2026, 12, 2, 0, 0, 0)
        merchants_data = []
        for m in MERCHANTS:
            m_id, name, cat, city, state, risk, fee = m
            # Simulate SCD Type 2 changes on Day 2 for 2 merchants!
            if stage == 2 and m_id == "MCH_1002":
                risk, fee = "HIGH", 2.450   # Veloce Electronics upgraded to HIGH risk + higher MDR fee
            elif stage == 2 and m_id == "MCH_1004":
                fee = 3.500                 # NovaGaming MDR fee increased after fraud burst
            merchants_data.append((m_id, name, cat, city, state, risk, fee, ts))

        cur.executemany("""
            INSERT INTO PAYFLOW_DW.RAW_EVENTS.RAW_MERCHANTS
            (merchant_id, merchant_name, merchant_category, city, state, risk_tier, mdr_fee_pct, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, merchants_data)
        print(f"[OK] Loaded {len(merchants_data)} merchants (SCD State {stage})")
    finally:
        cur.close()


if __name__ == "__main__":
    batches = build_batches()
    # Save local JSONL copies for reference
    for name, events in batches.items():
        with open(f"data_generator/batches/{name}.jsonl", "w", encoding="utf-8") as f:
            for ev in events:
                f.write(ev["raw_payload"] + "\n")

    conn = snowflake.connector.connect(**SF_CONFIG)
    try:
        upsert_merchants_snapshot_state(conn, stage=1)
        load_batch_to_snowflake(conn, "batch_1", batches["batch_1"])
        print("\nNext: Initialize dbt, run first dbt snapshot + dbt build on batch_1, then load batch_2 & batch_3!")
    finally:
        conn.close()