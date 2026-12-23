# Databricks notebook source
import json, os, random, csv
from datetime import datetime, timedelta, timezone

dbutils.widgets.dropdown("env", "dev", ["dev", "prod"])
ENV = dbutils.widgets.get("env").strip().lower()

def load_config(env: str) -> dict:
    for path in [
        f"/Volumes/workspace/rta_control/config_files/{env}.json",
        f"./configs/{env}.json",
        f"../configs/{env}.json",
    ]:
        if os.path.exists(path):
            with open(path, "r") as f:
                return json.load(f)
    raise FileNotFoundError(f"Config for env='{env}' not found.")

cfg = load_config(ENV)
SOURCE_VOL    = cfg["volumes"]["source"]
DAYS          = cfg["synthetic_data"]["days"]
RECS_PER_FILE = cfg["synthetic_data"]["records_per_file"]
UPDATE_RATIO  = cfg["synthetic_data"]["update_ratio"]
ERROR_RATIO   = cfg["synthetic_data"].get("error_ratio", 0.03)

# COMMAND ----------

COLUMNS = [
    "record_id","rta_source","file_date","ingestion_batch_id","investor_id",
    "folio_number","pan_hash","investor_name","date_of_birth","investor_type",
    "tax_status","kyc_status","kyc_updated_date","email","mobile_number",
    "occupation","address_line_1","city","state","postal_code","country",
    "bank_name","bank_account_hash","ifsc_code","nominee_flag","nominee_relationship",
    "scheme_code","scheme_name","asset_class","scheme_category","plan_type",
    "option_type","transaction_id","transaction_date","transaction_type",
    "transaction_status","transaction_channel","broker_arn","payment_mode",
    "gross_amount","stamp_duty","net_amount","nav","units",
    "unit_balance_after_txn","transaction_sub_type","settlement_date",
    "reversal_flag","source_record_version","last_updated_timestamp"
]

SCHEMES = [
    ("SC0001", "Nippon India Large Cap Fund", "Equity", "Large Cap"),
    ("SC0002", "HDFC Balanced Advantage Fund", "Hybrid", "Dynamic Asset Allocation"),
    ("SC0005", "Axis Liquid Fund", "Debt", "Liquid"),
    ("SC0007", "UTI Nifty 50 Index Fund", "Index", "Large Cap"),
]

# Previous 5 days EXCLUDING today: [today-5, today-4, today-3, today-2, today-1]
today = datetime.now(timezone.utc).date()
random.seed(today.toordinal())
dates = [today - timedelta(days=i) for i in range(DAYS, 0, -1)]

print(f"Generating {DAYS} days (excluding today={today}): {[str(d) for d in dates]}")

for src_name, prefix in [("CAMS", "CA"), ("KFIN", "KF")]:
    out_dir = f"{SOURCE_VOL}/{src_name}"
    dbutils.fs.mkdirs(out_dir)
    previous_records = []

    for day_idx, d in enumerate(dates):
        d_str = d.strftime("%Y-%m-%d")
        f_name = d.strftime("%Y%m%d") + ".csv"
        local_file = f"{out_dir}/{f_name}"
        rows = []

        # 1. Updated records from previous day (version=2) for MERGE update testing
        num_updates = int(RECS_PER_FILE * UPDATE_RATIO) if day_idx > 0 and previous_records else 0
        for upd_row in previous_records[:num_updates]:
            r = list(upd_row)
            r[2] = d_str
            r[3] = f"{src_name}_{d.strftime('%Y%m%d')}_BATCH01"
            r[35] = "SUCCESS"
            r[48] = "2"
            r[49] = f"{d_str}T18:30:00"
            rows.append(r)

        # 2. New records (version=1)
        new_count = RECS_PER_FILE - num_updates
        error_count = max(1, int(new_count * ERROR_RATIO)) if ERROR_RATIO > 0 else 0
        error_indices = set(random.sample(range(1, new_count + 1), min(error_count, new_count)))

        day_new_rows = []
        for idx in range(1, new_count + 1):
            inv_num = random.randint(1, 5000)
            sch = random.choice(SCHEMES)
            gross = round(random.uniform(5000, 150000), 2)
            stamp = round(gross * 0.00005, 2)
            net = round(gross + stamp, 2)
            nav = round(random.uniform(20, 250), 4)
            units = round(net / nav, 3)
            rec_id = f"{prefix}{d.strftime('%Y%m%d')}{idx:07d}"
            txn_id = f"TXN{prefix}{d.strftime('%Y%m%d')}{idx:06d}"

            row = [
                rec_id, src_name, d_str, f"{src_name}_{d.strftime('%Y%m%d')}_BATCH01",
                f"INV{inv_num:07d}", f"FOL{inv_num:08d}", f"PAN{inv_num:06d}",
                f"Investor {inv_num:05d}", "1985-05-15", "INDIVIDUAL", "INDIVIDUAL",
                random.choice(["VERIFIED", "PENDING"]), "2025-06-01",
                f"investor{inv_num:05d}@demo.in", f"98{inv_num:08d}"[:10],
                "SALARIED", f"Flat {idx}, Sample Residency", "Bengaluru", "Karnataka",
                "560001", "INDIA", "HDFC BANK", f"AC{inv_num:012d}", "HDFC0000123",
                "Y", "SPOUSE", sch[0], sch[1], sch[2], sch[3],
                random.choice(["DIRECT", "REGULAR"]), random.choice(["GROWTH", "IDCW"]),
                txn_id, d_str, random.choice(["SIP", "PURCHASE"]),
                random.choice(["SUCCESS", "PENDING"]), random.choice(["ONLINE", "DIRECT"]),
                "ARN-001", random.choice(["UPI", "NEFT", "NACH"]),
                f"{gross:.2f}", f"{stamp:.2f}", f"{net:.2f}", f"{nav:.4f}",
                f"{units:.3f}", f"{units + 100:.3f}", "FRESH",
                (d + timedelta(days=2)).strftime("%Y-%m-%d"), "N", "1",
                f"{d_str}T10:00:00"
            ]

            # 3. Inject realistic record-level errors into a few rows (Silver routes these to error_records)
            if idx in error_indices:
                err_kind = random.choice(["INVALID_NAV", "INVALID_GROSS_AMOUNT", "INVALID_TXN_DATE", "MISSING_INVESTOR_ID"])
                if err_kind == "INVALID_NAV":
                    row[42] = "-10.5000"
                elif err_kind == "INVALID_GROSS_AMOUNT":
                    row[39] = "0.00"
                elif err_kind == "INVALID_TXN_DATE":
                    row[33] = "invalid-date"
                elif err_kind == "MISSING_INVESTOR_ID":
                    row[4] = ""
            else:
                day_new_rows.append(row)

            rows.append(row)

        previous_records = day_new_rows
        with open(local_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(COLUMNS)
            writer.writerows(rows)

        print(f"[GENERATED] {local_file} -> {len(rows)} rows ({num_updates} updates, {new_count - len(error_indices)} valid new, {len(error_indices)} error rows)")
