# Databricks notebook source
import json, os, smtplib, traceback, uuid
from email.message import EmailMessage
from datetime import datetime, timezone
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from delta.tables import DeltaTable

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
                cfg = json.load(f)
            print(f"[CONFIG] Loaded '{env}' from {path}")
            return cfg
    raise FileNotFoundError(f"Config for env='{env}' not found.")

cfg = load_config(ENV)

BRONZE_CAMS  = cfg["tables"]["bronze_cams"]
BRONZE_KFIN  = cfg["tables"]["bronze_kfin"]
SILVER_TABLE = cfg["tables"]["silver_transactions"]
ERROR_TABLE  = cfg["tables"]["error_records"]
LOG_TABLE    = cfg["tables"]["pipeline_logs"]
ALERT_EMAIL  = cfg["alert_email"].strip()
SECRET_SCOPE = cfg["secret_scope"]

RUN_ID     = str(uuid.uuid4())
BATCH_ID   = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + str(uuid.uuid4())[:8]
START_TIME = datetime.now(timezone.utc)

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

def run_with_alert(step_fn, step_name: str):
    try:
        return step_fn()
    except Exception as exc:
        err_msg = f"[{step_name}] {type(exc).__name__}: {exc}\n{traceback.format_exc()}"[:2000]
        spark.createDataFrame([(
            str(uuid.uuid4()), RUN_ID, BATCH_ID, "ALL", None,
            "SILVER", type(exc).__name__, err_msg, datetime.now(timezone.utc)
        )], T.StructType([
            T.StructField("error_id", T.StringType()), T.StructField("run_id", T.StringType()),
            T.StructField("batch_id", T.StringType()), T.StructField("source_name", T.StringType()),
            T.StructField("source_file", T.StringType()), T.StructField("layer_name", T.StringType()),
            T.StructField("error_type", T.StringType()), T.StructField("error_message", T.StringType()),
            T.StructField("error_timestamp", T.TimestampType()),
        ])).write.mode("append").saveAsTable(ERROR_TABLE)

        spark.createDataFrame([(
            RUN_ID, BATCH_ID, "ALL", "SILVER", "02_Silver_Transformation",
            START_TIME, datetime.now(timezone.utc), 0, 0, 0, 0, "FAILED", err_msg
        )], T.StructType([
            T.StructField("run_id", T.StringType()), T.StructField("batch_id", T.StringType()),
            T.StructField("source_name", T.StringType()), T.StructField("layer_name", T.StringType()),
            T.StructField("notebook_name", T.StringType()), T.StructField("start_time", T.TimestampType()),
            T.StructField("end_time", T.TimestampType()), T.StructField("records_read", T.LongType()),
            T.StructField("records_inserted", T.LongType()), T.StructField("records_updated", T.LongType()),
            T.StructField("records_rejected", T.LongType()), T.StructField("status", T.StringType()),
            T.StructField("error_message", T.StringType()),
        ])).write.mode("append").saveAsTable(LOG_TABLE)

        send_alert_email(
            subject=f"[FAILED] 02_Silver_Transformation ({ENV} | {step_name})",
            body=f"Run ID: {RUN_ID}\nBatch ID: {BATCH_ID}\n\n{err_msg}",
            to_email=ALERT_EMAIL,
        )
        raise

# COMMAND ----------

def step_read_and_cast():
    df_cams = spark.table(BRONZE_CAMS).withColumn("source_system", F.lit("CAMS"))
    df_kfin = spark.table(BRONZE_KFIN).withColumn("source_system", F.lit("KFIN"))

    df_raw = df_cams.unionByName(df_kfin, allowMissingColumns=True)
    rec_read = df_raw.count()

    for c, dtype in df_raw.dtypes:
        if dtype == "string":
            df_raw = df_raw.withColumn(c, F.trim(F.col(c)))

    df_casted = (
        df_raw
        .withColumn("file_date", F.to_date("file_date"))
        .withColumn("date_of_birth", F.to_date("date_of_birth"))
        .withColumn("kyc_updated_date", F.to_date("kyc_updated_date"))
        .withColumn("transaction_date", F.to_date("transaction_date"))
        .withColumn("settlement_date", F.to_date("settlement_date"))
        .withColumn("last_updated_timestamp", F.to_timestamp("last_updated_timestamp"))
        .withColumn("gross_amount", F.col("gross_amount").cast("decimal(18,2)"))
        .withColumn("stamp_duty", F.col("stamp_duty").cast("decimal(18,2)"))
        .withColumn("net_amount", F.col("net_amount").cast("decimal(18,2)"))
        .withColumn("nav", F.col("nav").cast("decimal(18,4)"))
        .withColumn("units", F.col("units").cast("decimal(18,4)"))
        .withColumn("unit_balance_after_txn", F.col("unit_balance_after_txn").cast("decimal(18,4)"))
        .withColumn("source_record_version", F.col("source_record_version").cast("int"))
        .withColumn("rta_source", F.upper("rta_source"))
        .withColumn("transaction_status", F.upper("transaction_status"))
        .withColumn("transaction_type", F.upper("transaction_type"))
        .withColumn("kyc_status", F.upper("kyc_status"))
        .withColumn("plan_type", F.upper("plan_type"))
        .withColumn("option_type", F.upper("option_type"))
        .withColumn("reversal_flag", F.upper("reversal_flag"))
    )
    print(f"Records read from Bronze: {rec_read}")
    return df_casted, rec_read

df_typed, records_read = run_with_alert(step_read_and_cast, "read_and_cast")

# COMMAND ----------

def step_validate_and_dedupe():
    error_reason = (
        F.when(F.col("record_id").isNull() | (F.col("record_id") == ""), F.lit("MISSING_RECORD_ID"))
         .when(F.col("transaction_id").isNull() | (F.col("transaction_id") == ""), F.lit("MISSING_TRANSACTION_ID"))
         .when(F.col("investor_id").isNull() | (F.col("investor_id") == ""), F.lit("MISSING_INVESTOR_ID"))
         .when(F.col("folio_number").isNull() | (F.col("folio_number") == ""), F.lit("MISSING_FOLIO_NUMBER"))
         .when(F.col("scheme_code").isNull() | (F.col("scheme_code") == ""), F.lit("MISSING_SCHEME_CODE"))
         .when(F.col("transaction_date").isNull(), F.lit("INVALID_TRANSACTION_DATE"))
         .when(F.col("gross_amount").isNull() | (F.col("gross_amount") == 0), F.lit("INVALID_GROSS_AMOUNT"))
         .when(F.col("nav").isNull() | (F.col("nav") <= 0), F.lit("INVALID_NAV"))
         .when(F.col("units").isNull() | (F.col("units") < 0), F.lit("INVALID_UNITS"))
         .when(~F.col("rta_source").isin("CAMS", "KFIN"), F.lit("INVALID_RTA_SOURCE"))
    )

    df_checked = df_typed.withColumn("_error_type", error_reason)
    df_invalid = df_checked.filter(F.col("_error_type").isNotNull())
    inv_cnt = df_invalid.count()

    if inv_cnt > 0:
        df_err = df_invalid.select(
            F.expr("uuid()").alias("error_id"),
            F.lit(RUN_ID).alias("run_id"),
            F.lit(BATCH_ID).alias("batch_id"),
            F.col("source_system").alias("source_name"),
            F.col("src_filename").alias("source_file"),
            F.lit("SILVER").alias("layer_name"),
            F.col("_error_type").alias("error_type"),
            F.concat(F.lit("record_id="), F.coalesce("record_id", F.lit("NULL")), F.lit(" failed "), F.col("_error_type")).alias("error_message"),
            F.current_timestamp().alias("error_timestamp")
        )
        df_err.write.mode("append").saveAsTable(ERROR_TABLE)

    w = Window.partitionBy("record_id").orderBy(
        F.col("source_record_version").desc_nulls_last(),
        F.col("last_updated_timestamp").desc_nulls_last(),
        F.col("inserted_at").desc_nulls_last()
    )

    df_val = (
        df_checked.filter(F.col("_error_type").isNull())
        .drop("_error_type")
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("silver_batch_id", F.lit(BATCH_ID))
        .withColumn("silver_updated_at", F.current_timestamp())
    )

    val_cnt = df_val.count()
    print(f"Valid (deduped): {val_cnt} | Invalid (rejected): {inv_cnt}")
    return df_val, val_cnt, inv_cnt

df_valid, valid_count, invalid_count = run_with_alert(step_validate_and_dedupe, "validate_and_dedupe")

# COMMAND ----------

def step_merge_and_log():
    if not spark.catalog.tableExists(SILVER_TABLE):
        df_valid.write.format("delta").mode("overwrite").saveAsTable(SILVER_TABLE)
    else:
        dt = DeltaTable.forName(spark, SILVER_TABLE)
        (
            dt.alias("tgt")
            .merge(df_valid.alias("src"), "tgt.record_id = src.record_id")
            .whenMatchedUpdateAll(
                condition="src.source_record_version >= tgt.source_record_version OR src.last_updated_timestamp > tgt.last_updated_timestamp"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    log_row = [(
        RUN_ID, BATCH_ID, "ALL", "SILVER", "02_Silver_Transformation",
        START_TIME, datetime.now(timezone.utc),
        int(records_read), int(valid_count), 0, int(invalid_count), "SUCCESS", None
    )]
    log_schema = T.StructType([
        T.StructField("run_id", T.StringType()), T.StructField("batch_id", T.StringType()),
        T.StructField("source_name", T.StringType()), T.StructField("layer_name", T.StringType()),
        T.StructField("notebook_name", T.StringType()), T.StructField("start_time", T.TimestampType()),
        T.StructField("end_time", T.TimestampType()), T.StructField("records_read", T.LongType()),
        T.StructField("records_inserted", T.LongType()), T.StructField("records_updated", T.LongType()),
        T.StructField("records_rejected", T.LongType()), T.StructField("status", T.StringType()),
        T.StructField("error_message", T.StringType()),
    ])
    spark.createDataFrame(log_row, log_schema).write.mode("append").saveAsTable(LOG_TABLE)
    print(f"Silver table count: {spark.table(SILVER_TABLE).count()}")

run_with_alert(step_merge_and_log, "merge_and_log")
