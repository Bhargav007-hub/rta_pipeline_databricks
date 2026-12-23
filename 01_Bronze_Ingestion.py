# Databricks notebook source
# MAGIC %pip install openpyxl

# COMMAND ----------

import json, os, hashlib, smtplib, traceback, uuid
from email.message import EmailMessage
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T
from delta.tables import DeltaTable

dbutils.widgets.dropdown("env", "dev", ["dev", "prod"])
dbutils.widgets.dropdown("source_name", "ALL", ["ALL", "CAMS", "KFIN"])

ENV = dbutils.widgets.get("env").strip().lower()
source_param = dbutils.widgets.get("source_name").upper()

def load_config(env: str) -> dict:
    for path in [
        f"/Volumes/workspace/rta_control/config_files/{env}.json",
        f"./configs/{env}.json",
        f"../configs/{env}.json",
    ]:
        if os.path.exists(path):
            with open(path, "r") as f:
                cfg = json.load(f)
            print(f"[CONFIG] Loaded '{env}' from {path}")
            return cfg
    raise FileNotFoundError(f"Config for env='{env}' not found.")

cfg = load_config(ENV)

BASE_PATH      = cfg["volumes"]["source"]
ARCHIVE_VOL    = cfg["volumes"]["archive"]
QUARANTINE_VOL = cfg["volumes"]["quarantine"]
LOOKUP_TABLE   = cfg["tables"]["source_lookup"]
TRACKER_TABLE  = cfg["tables"]["file_tracker"]
ERROR_TABLE    = cfg["tables"]["error_records"]
LOG_TABLE      = cfg["tables"]["pipeline_logs"]
ALERT_EMAIL    = cfg["alert_email"].strip()
SECRET_SCOPE   = cfg["secret_scope"]

RUN_ID   = str(uuid.uuid4())
BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + str(uuid.uuid4())[:8]

print(f"ENV: {ENV} | Source: {source_param} | RUN_ID: {RUN_ID} | BATCH_ID: {BATCH_ID}")

# COMMAND ----------

# Seed source_lookup dynamically using config values (zero hardcoding)
spark.sql(f"""
MERGE INTO {LOOKUP_TABLE} AS tgt
USING (
  SELECT 'CAMS' AS source_name, 'csv' AS file_format,
         '{BASE_PATH}/CAMS' AS source_path,
         '{cfg["tables"]["bronze_cams"]}' AS target_table, true AS is_active,
         ARRAY(
           'record_id','rta_source','file_date','ingestion_batch_id','investor_id',
           'folio_number','pan_hash','investor_name','date_of_birth','investor_type',
           'tax_status','kyc_status','kyc_updated_date','email','mobile_number',
           'occupation','address_line_1','city','state','postal_code','country',
           'bank_name','bank_account_hash','ifsc_code','nominee_flag','nominee_relationship',
           'scheme_code','scheme_name','asset_class','scheme_category','plan_type',
           'option_type','transaction_id','transaction_date','transaction_type',
           'transaction_status','transaction_channel','broker_arn','payment_mode',
           'gross_amount','stamp_duty','net_amount','nav','units',
           'unit_balance_after_txn','transaction_sub_type','settlement_date',
           'reversal_flag','source_record_version','last_updated_timestamp'
         ) AS expected_columns
  UNION ALL
  SELECT 'KFIN', 'csv',
         '{BASE_PATH}/KFIN',
         '{cfg["tables"]["bronze_kfin"]}', true,
         ARRAY(
           'record_id','rta_source','file_date','ingestion_batch_id','investor_id',
           'folio_number','pan_hash','investor_name','date_of_birth','investor_type',
           'tax_status','kyc_status','kyc_updated_date','email','mobile_number',
           'occupation','address_line_1','city','state','postal_code','country',
           'bank_name','bank_account_hash','ifsc_code','nominee_flag','nominee_relationship',
           'scheme_code','scheme_name','asset_class','scheme_category','plan_type',
           'option_type','transaction_id','transaction_date','transaction_type',
           'transaction_status','transaction_channel','broker_arn','payment_mode',
           'gross_amount','stamp_duty','net_amount','nav','units',
           'unit_balance_after_txn','transaction_sub_type','settlement_date',
           'reversal_flag','source_record_version','last_updated_timestamp'
         )
) AS src
ON tgt.source_name = src.source_name
WHEN MATCHED THEN UPDATE SET
  tgt.file_format = src.file_format, tgt.source_path = src.source_path,
  tgt.target_table = src.target_table, tgt.is_active = src.is_active,
  tgt.expected_columns = src.expected_columns, tgt.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
  source_name, file_format, source_path, target_table,
  is_active, expected_columns, created_at, updated_at
) VALUES (
  src.source_name, src.file_format, src.source_path, src.target_table,
  src.is_active, src.expected_columns, current_timestamp(), current_timestamp()
)
""")
print("source_lookup synced.")

# COMMAND ----------

def send_alert_email(subject: str, body: str, to_email: str):
    if not to_email:
        return False
    try:
        smtp_host = dbutils.secrets.get(SECRET_SCOPE, "smtp_host")
        smtp_port = int(dbutils.secrets.get(SECRET_SCOPE, "smtp_port"))
        smtp_user = dbutils.secrets.get(SECRET_SCOPE, "smtp_user")
        smtp_pass = dbutils.secrets.get(SECRET_SCOPE, "smtp_password")

        msg = EmailMessage()
        msg["Subject"], msg["From"], msg["To"] = subject, smtp_user, to_email
        msg.set_content(body)

        with smtplib.SMTP(smtp_host, smtp_port, timeout=15) as server:
            server.starttls()
            server.login(smtp_user, smtp_pass)
            server.send_message(msg)
        print(f"[EMAIL SENT] {subject} -> {to_email}")
        return True
    except Exception as mail_err:
        print(f"[EMAIL WARNING] {mail_err} — configure Databricks Job Notifications as fallback.")
        return False

def compute_file_fingerprint(file_path: str) -> str:
    local_path = file_path.replace("dbfs:", "")
    sha = hashlib.sha256()
    with open(local_path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            sha.update(chunk)
    return sha.hexdigest()

def log_pipeline(source_name, layer_name, notebook_name, start_time, rec_read, rec_ins, rec_upd, rec_rej, status, err_msg=None):
    row = [(
        RUN_ID, BATCH_ID, source_name, layer_name, notebook_name,
        start_time, datetime.now(timezone.utc),
        int(rec_read), int(rec_ins), int(rec_upd), int(rec_rej),
        status, str(err_msg)[:2000] if err_msg else None
    )]
    schema = T.StructType([
        T.StructField("run_id", T.StringType()), T.StructField("batch_id", T.StringType()),
        T.StructField("source_name", T.StringType()), T.StructField("layer_name", T.StringType()),
        T.StructField("notebook_name", T.StringType()), T.StructField("start_time", T.TimestampType()),
        T.StructField("end_time", T.TimestampType()), T.StructField("records_read", T.LongType()),
        T.StructField("records_inserted", T.LongType()), T.StructField("records_updated", T.LongType()),
        T.StructField("records_rejected", T.LongType()), T.StructField("status", T.StringType()),
        T.StructField("error_message", T.StringType()),
    ])
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(LOG_TABLE)

def log_file_error(source_name, source_file, layer_name, error_type, error_message):
    row = [(
        str(uuid.uuid4()), RUN_ID, BATCH_ID, source_name, source_file,
        layer_name, error_type, str(error_message)[:2000], datetime.now(timezone.utc)
    )]
    schema = T.StructType([
        T.StructField("error_id", T.StringType()), T.StructField("run_id", T.StringType()),
        T.StructField("batch_id", T.StringType()), T.StructField("source_name", T.StringType()),
        T.StructField("source_file", T.StringType()), T.StructField("layer_name", T.StringType()),
        T.StructField("error_type", T.StringType()), T.StructField("error_message", T.StringType()),
        T.StructField("error_timestamp", T.TimestampType()),
    ])
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(ERROR_TABLE)

def update_tracker(source_name, file_name, file_path, fingerprint, status, rec_read=0, err_msg=None):
    row = [(
        source_name, file_name, file_path, fingerprint, BATCH_ID,
        status, int(rec_read), datetime.now(timezone.utc),
        str(err_msg)[:2000] if err_msg else None
    )]
    schema = T.StructType([
        T.StructField("source_name", T.StringType()), T.StructField("file_name", T.StringType()),
        T.StructField("file_path", T.StringType()), T.StructField("file_fingerprint", T.StringType()),
        T.StructField("batch_id", T.StringType()), T.StructField("processing_status", T.StringType()),
        T.StructField("records_read", T.LongType()), T.StructField("processed_at", T.TimestampType()),
        T.StructField("error_message", T.StringType()),
    ])
    spark.createDataFrame(row, schema).write.mode("append").saveAsTable(TRACKER_TABLE)

def already_processed(source_name: str, file_path: str, fingerprint: str) -> bool:
    return (
        spark.table(TRACKER_TABLE)
        .filter(
            (F.col("source_name") == source_name)
            & (F.col("file_path") == file_path)
            & (F.col("file_fingerprint") == fingerprint)
            & (F.col("processing_status") == "SUCCESS")
        )
        .count() > 0
    )

# COMMAND ----------

configs = spark.table(LOOKUP_TABLE).filter(F.col("is_active") == True)
if source_param != "ALL":
    configs = configs.filter(F.col("source_name") == source_param)

overall_failures = 0

for cfg_row in configs.collect():
    src = cfg_row["source_name"]
    src_path = cfg_row["source_path"]
    target_table = cfg_row["target_table"]
    expected_cols = [c.lower().strip() for c in cfg_row["expected_columns"]]
    start_time = datetime.now(timezone.utc)
    total_read, total_loaded, total_failed = 0, 0, 0

    print(f"\n=== Processing Bronze: {src} -> {target_table} ===")
    files = [
        f for f in dbutils.fs.ls(src_path)
        if not f.isDir() and f.name.lower().endswith((".csv", ".xlsx", ".xls"))
    ]

    for f_info in sorted(files, key=lambda x: x.name):
        f_name = f_info.name
        f_path = f_info.path.replace("dbfs:", "")
        fp = "UNKNOWN"
        try:
            fp = compute_file_fingerprint(f_path)
            if already_processed(src, f_path, fp):
                print(f"  [SKIP] Already processed: {f_name}")
                now_utc = datetime.now(timezone.utc)
                year_dir, month_dir, ts_tag = now_utc.strftime("%Y"), now_utc.strftime("%m"), now_utc.strftime("%Y%m%d_%H%M%S")
                archive_dir = f"{ARCHIVE_VOL}/{src}/{year_dir}/{month_dir}"
                dbutils.fs.mkdirs(archive_dir)
                archive_dest = f"{archive_dir}/{ts_tag}_{f_name}"
                dbutils.fs.mv(f_path, archive_dest)
                continue

            if f_name.lower().endswith(".csv"):
                df = spark.read.option("header", "true").option("inferSchema", "false").csv(f_path)
            else:
                import pandas as pd
                pdf = pd.read_excel(f_path, dtype=str)
                df = spark.createDataFrame(pdf)

            df = df.toDF(*[c.strip().lower() for c in df.columns])
            missing_cols = set(expected_cols) - set(df.columns)
            if missing_cols:
                raise ValueError(f"Schema mismatch. Missing columns: {sorted(missing_cols)}")

            rec_count = df.count()
            total_read += rec_count

            df = (
                df.withColumn("src_filename", F.lit(f_name))
                  .withColumn("src_filepath", F.lit(f_path))
                  .withColumn("file_fingerprint", F.lit(fp))
                  .withColumn("batch_id", F.lit(BATCH_ID))
                  .withColumn("inserted_at", F.current_timestamp())
                  .withColumn("updated_at", F.current_timestamp())
            )

            if not spark.catalog.tableExists(target_table):
                df.write.format("delta").mode("overwrite").saveAsTable(target_table)
            else:
                dt = DeltaTable.forName(spark, target_table)
                (
                    dt.alias("tgt")
                    .merge(df.alias("src"), "tgt.record_id = src.record_id")
                    .whenMatchedUpdateAll()
                    .whenNotMatchedInsertAll()
                    .execute()
                )

            update_tracker(src, f_name, f_path, fp, "SUCCESS", rec_count)
            total_loaded += rec_count
            print(f"  [OK] {f_name} -> {rec_count} rows")

            # Data Archival: move processed file out of source_files to archive_files
            now_utc = datetime.now(timezone.utc)
            year_dir, month_dir, ts_tag = now_utc.strftime("%Y"), now_utc.strftime("%m"), now_utc.strftime("%Y%m%d_%H%M%S")
            archive_dir = f"{ARCHIVE_VOL}/{src}/{year_dir}/{month_dir}"
            dbutils.fs.mkdirs(archive_dir)
            archive_dest = f"{archive_dir}/{ts_tag}_{f_name}"
            dbutils.fs.mv(f_path, archive_dest)
            print(f"  [ARCHIVED] -> {archive_dest}")

        except Exception as e:
            total_failed += 1
            overall_failures += 1
            update_tracker(src, f_name, f_path, fp, "FAILED", 0, str(e))
            log_file_error(src, f_name, "BRONZE", type(e).__name__, str(e))
            print(f"  [FAILED] {f_name}: {e}")

            ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            quarantine_dest = f"{QUARANTINE_VOL}/{src}/{ts_tag}_{f_name}"
            dbutils.fs.mv(f_path, quarantine_dest)
            print(f"  [QUARANTINED] -> {quarantine_dest}")

    status = "SUCCESS" if total_failed == 0 else "FAILED"
    err_summary = f"{total_failed} file(s) failed in {src}" if total_failed > 0 else None
    log_pipeline(src, "BRONZE", "01_Bronze_Ingestion", start_time, total_read, total_loaded, 0, total_failed, status, err_summary)

if overall_failures > 0:
    send_alert_email(
        subject=f"[FAILED] 01_Bronze_Ingestion ({ENV})",
        body=f"Run ID: {RUN_ID}\nBatch ID: {BATCH_ID}\nFailed files: {overall_failures}",
        to_email=ALERT_EMAIL,
    )
    raise RuntimeError(f"Bronze ingestion failed for {overall_failures} file(s). Check {ERROR_TABLE}.")

# COMMAND ----------

display(spark.sql(f"""
SELECT 'CAMS' AS source, COUNT(*) AS row_cnt FROM {cfg["tables"]["bronze_cams"]}
UNION ALL
SELECT 'KFIN' AS source, COUNT(*) AS row_cnt FROM {cfg["tables"]["bronze_kfin"]}
"""))
