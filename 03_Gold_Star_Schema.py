# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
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

SILVER_TABLE = cfg["tables"]["silver_transactions"]
DIM_DATE     = cfg["tables"]["gold_dim_date"]
DIM_RTA      = cfg["tables"]["gold_dim_rta"]
DIM_INVESTOR = cfg["tables"]["gold_dim_investor"]
DIM_SCHEME   = cfg["tables"]["gold_dim_scheme"]
DIM_FOLIO    = cfg["tables"]["gold_dim_folio"]
FACT_TABLE   = cfg["tables"]["gold_fact_transaction"]
AGG_TXN_DAILY        = cfg["tables"]["gold_agg_txn_daily"]
AGG_SCHEME_MONTHLY   = cfg["tables"]["gold_agg_scheme_monthly"]
AGG_INVESTOR_SUMMARY = cfg["tables"]["gold_agg_investor_summary"]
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
            "GOLD", type(exc).__name__, err_msg, datetime.now(timezone.utc)
        )], T.StructType([
            T.StructField("error_id", T.StringType()), T.StructField("run_id", T.StringType()),
            T.StructField("batch_id", T.StringType()), T.StructField("source_name", T.StringType()),
            T.StructField("source_file", T.StringType()), T.StructField("layer_name", T.StringType()),
            T.StructField("error_type", T.StringType()), T.StructField("error_message", T.StringType()),
            T.StructField("error_timestamp", T.TimestampType()),
        ])).write.mode("append").saveAsTable(ERROR_TABLE)

        spark.createDataFrame([(
            RUN_ID, BATCH_ID, "ALL", "GOLD", "03_Gold_Star_Schema",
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
            subject=f"[FAILED] 03_Gold_Star_Schema ({ENV} | {step_name})",
            body=f"Run ID: {RUN_ID}\nBatch ID: {BATCH_ID}\n\n{err_msg}",
            to_email=ALERT_EMAIL,
        )
        raise

df_s = spark.table(SILVER_TABLE)

# COMMAND ----------

def upsert_dim(df, table_name, key_col):
    if not spark.catalog.tableExists(table_name):
        df.write.format("delta").mode("overwrite").saveAsTable(table_name)
    else:
        DeltaTable.forName(spark, table_name).alias("tgt").merge(
            df.alias("src"), f"tgt.{key_col} = src.{key_col}"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

def step_load_dimensions():
    # 1. dim_date
    dim_date = (
        df_s.select(F.col("transaction_date").alias("date_val")).distinct()
        .union(df_s.select(F.col("settlement_date").alias("date_val")).distinct())
        .union(df_s.select(F.col("file_date").alias("date_val")).distinct())
        .filter(F.col("date_val").isNotNull())
        .distinct()
        .select(
            F.date_format("date_val", "yyyyMMdd").cast("int").alias("date_key"),
            F.col("date_val").alias("full_date"),
            F.year("date_val").alias("year"),
            F.quarter("date_val").alias("quarter"),
            F.month("date_val").alias("month"),
            F.date_format("date_val", "MMMM").alias("month_name"),
            F.dayofmonth("date_val").alias("day_of_month"),
            F.date_format("date_val", "EEEE").alias("day_name"),
        )
    )
    unknown_date = spark.createDataFrame([(-1, None, None, None, None, "UNKNOWN", None, "UNKNOWN")], dim_date.schema)
    upsert_dim(dim_date.unionByName(unknown_date), DIM_DATE, "date_key")

    # 2. dim_rta
    dim_rta = (
        df_s.select("rta_source").distinct()
        .select(
            F.md5(F.col("rta_source")).alias("rta_key"),
            F.col("rta_source").alias("rta_code"),
            F.when(F.col("rta_source") == "CAMS", "Computer Age Management Services")
             .when(F.col("rta_source") == "KFIN", "KFin Technologies")
             .otherwise("UNKNOWN").alias("rta_name")
        )
    )
    unknown_rta = spark.createDataFrame([("-1", "UNKNOWN", "UNKNOWN")], dim_rta.schema)
    upsert_dim(dim_rta.unionByName(unknown_rta), DIM_RTA, "rta_key")

    # 3. dim_investor (SCD Type 1 - latest record per investor_id)
    w_inv = Window.partitionBy("investor_id").orderBy(F.col("last_updated_timestamp").desc_nulls_last())
    dim_investor = (
        df_s.withColumn("_rn", F.row_number().over(w_inv)).filter(F.col("_rn") == 1)
        .select(
            F.md5("investor_id").alias("investor_key"),
            "investor_id", "pan_hash", "investor_name", "date_of_birth",
            "investor_type", "tax_status", "kyc_status", "kyc_updated_date",
            "email", "mobile_number", "occupation", "city", "state", "postal_code", "country"
        )
    )
    unknown_inv = spark.createDataFrame([("-1", "UNKNOWN", None, "UNKNOWN", None, None, None, None, None, None, None, None, None, None, None, None)], dim_investor.schema)
    upsert_dim(dim_investor.unionByName(unknown_inv), DIM_INVESTOR, "investor_key")

    # 4. dim_scheme (SCD Type 1)
    w_sch = Window.partitionBy("scheme_code").orderBy(F.col("last_updated_timestamp").desc_nulls_last())
    dim_scheme = (
        df_s.withColumn("_rn", F.row_number().over(w_sch)).filter(F.col("_rn") == 1)
        .select(
            F.md5("scheme_code").alias("scheme_key"),
            "scheme_code", "scheme_name", "asset_class", "scheme_category", "plan_type", "option_type"
        )
    )
    unknown_sch = spark.createDataFrame([("-1", "UNKNOWN", "UNKNOWN", None, None, None, None)], dim_scheme.schema)
    upsert_dim(dim_scheme.unionByName(unknown_sch), DIM_SCHEME, "scheme_key")

    # 5. dim_folio (SCD Type 1)
    w_fol = Window.partitionBy("folio_number").orderBy(F.col("last_updated_timestamp").desc_nulls_last())
    dim_folio = (
        df_s.withColumn("_rn", F.row_number().over(w_fol)).filter(F.col("_rn") == 1)
        .select(
            F.md5("folio_number").alias("folio_key"),
            "folio_number", "investor_id", "bank_name", "ifsc_code", "nominee_flag", "nominee_relationship"
        )
    )
    unknown_fol = spark.createDataFrame([("-1", "UNKNOWN", "UNKNOWN", None, None, None, None)], dim_folio.schema)
    upsert_dim(dim_folio.unionByName(unknown_fol), DIM_FOLIO, "folio_key")

    print("Dimensions loaded successfully.")

run_with_alert(step_load_dimensions, "load_dimensions")

# COMMAND ----------

def step_load_fact_and_log():
    fact_df = (
        df_s.alias("s")
        .join(spark.table(DIM_DATE).select(F.col("date_key"), F.col("full_date")).alias("d"),
              F.col("s.transaction_date") == F.col("d.full_date"), "left")
        .join(spark.table(DIM_RTA).select("rta_key", "rta_code").alias("r"),
              F.col("s.rta_source") == F.col("r.rta_code"), "left")
        .join(spark.table(DIM_INVESTOR).select("investor_key", "investor_id").alias("i"),
              F.col("s.investor_id") == F.col("i.investor_id"), "left")
        .join(spark.table(DIM_SCHEME).select("scheme_key", "scheme_code").alias("sc"),
              F.col("s.scheme_code") == F.col("sc.scheme_code"), "left")
        .join(spark.table(DIM_FOLIO).select("folio_key", "folio_number").alias("f"),
              F.col("s.folio_number") == F.col("f.folio_number"), "left")
        .select(
            F.col("s.record_id"),
            F.col("s.transaction_id"),
            F.coalesce(F.col("d.date_key"), F.lit(-1)).alias("date_key"),
            F.coalesce(F.col("r.rta_key"), F.lit("-1")).alias("rta_key"),
            F.coalesce(F.col("i.investor_key"), F.lit("-1")).alias("investor_key"),
            F.coalesce(F.col("sc.scheme_key"), F.lit("-1")).alias("scheme_key"),
            F.coalesce(F.col("f.folio_key"), F.lit("-1")).alias("folio_key"),
            F.col("s.transaction_type"),
            F.col("s.transaction_sub_type"),
            F.col("s.transaction_status"),
            F.col("s.transaction_channel"),
            F.col("s.broker_arn"),
            F.col("s.payment_mode"),
            F.col("s.reversal_flag"),
            F.col("s.settlement_date"),
            F.col("s.gross_amount"),
            F.col("s.stamp_duty"),
            F.col("s.net_amount"),
            F.col("s.nav"),
            F.col("s.units"),
            F.col("s.unit_balance_after_txn"),
            F.col("s.src_filename"),
            F.col("s.source_record_version"),
            F.col("s.last_updated_timestamp"),
            F.lit(BATCH_ID).alias("gold_batch_id"),
            F.current_timestamp().alias("gold_updated_at")
        )
    )

    if not spark.catalog.tableExists(FACT_TABLE):
        fact_df.write.format("delta").mode("overwrite").saveAsTable(FACT_TABLE)
    else:
        DeltaTable.forName(spark, FACT_TABLE).alias("tgt").merge(
            fact_df.alias("src"), "tgt.record_id = src.record_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

    fact_cnt = spark.table(FACT_TABLE).count()

    log_row = [(
        RUN_ID, BATCH_ID, "ALL", "GOLD", "03_Gold_Star_Schema",
        START_TIME, datetime.now(timezone.utc),
        int(df_s.count()), int(fact_cnt), 0, 0, "SUCCESS", None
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
    print(f"fact_transaction count: {fact_cnt}")

run_with_alert(step_load_fact_and_log, "load_fact_and_log")

# COMMAND ----------

# DBTITLE 1,Build gold aggregate tables
def step_build_aggregates():
    """Derived aggregate tables, rebuilt (overwrite) from the star schema each run."""
    base = (
        spark.table(FACT_TABLE)
        .join(spark.table(DIM_DATE).select("date_key", "full_date", "year", "month"), "date_key")
        .join(spark.table(DIM_RTA).select("rta_key", "rta_code"), "rta_key")
        .join(spark.table(DIM_SCHEME).select("scheme_key", "scheme_code", "scheme_name", "asset_class"), "scheme_key")
        .join(spark.table(DIM_INVESTOR).select("investor_key", "investor_id", "investor_name", "kyc_status", "city", "state"), "investor_key")
    )

    # 1. agg_txn_daily - daily transaction rollup per rta / scheme / transaction type
    agg_txn_daily = (
        base.groupBy("date_key", "full_date", "rta_code", "scheme_code", "scheme_name", "transaction_type")
        .agg(
            F.countDistinct("record_id").alias("txn_count"),
            F.sum("gross_amount").alias("total_gross_amount"),
            F.sum("net_amount").alias("total_net_amount"),
            F.sum("stamp_duty").alias("total_stamp_duty"),
            F.sum("units").alias("total_units"),
            F.avg("nav").alias("avg_nav"),
        )
        .withColumn("gold_batch_id", F.lit(BATCH_ID))
        .withColumn("gold_updated_at", F.current_timestamp())
    )
    agg_txn_daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(AGG_TXN_DAILY)

    # 2. agg_scheme_monthly - monthly scheme flows (units >= 0 => inflow, units < 0 => outflow)
    _u = F.coalesce(F.col("units"), F.lit(0.0))
    _g = F.coalesce(F.col("gross_amount"), F.lit(0.0))
    agg_scheme_monthly = (
        base
        .groupBy("year", "month", "scheme_code", "scheme_name", "asset_class")
        .agg(
            F.countDistinct("record_id").alias("txn_count"),
            F.countDistinct("investor_key").alias("investor_count"),
            F.sum(F.when(_u >= 0, _g).otherwise(F.lit(0.0))).alias("total_inflow_amount"),
            F.sum(F.when(_u < 0, _g).otherwise(F.lit(0.0))).alias("total_outflow_amount"),
            F.sum(_u).alias("net_units"),
            F.sum(F.when(_u > 0, _u).otherwise(F.lit(0.0))).alias("units_purchased"),
            F.sum(F.when(_u < 0, _u).otherwise(F.lit(0.0))).alias("units_redeemed"),
            F.avg("nav").alias("avg_nav"),
        )
        .withColumn("net_flow_amount", F.col("total_inflow_amount") - F.col("total_outflow_amount"))
        .withColumn("gold_batch_id", F.lit(BATCH_ID))
        .withColumn("gold_updated_at", F.current_timestamp())
    )
    agg_scheme_monthly.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(AGG_SCHEME_MONTHLY)

    # 3. agg_investor_summary - per-investor activity summary
    agg_investor_summary = (
        base.groupBy("investor_key", "investor_id", "investor_name", "kyc_status", "city", "state")
        .agg(
            F.countDistinct("record_id").alias("txn_count"),
            F.countDistinct("scheme_key").alias("scheme_count"),
            F.min("full_date").alias("first_txn_date"),
            F.max("full_date").alias("last_txn_date"),
            F.sum(F.when(_u >= 0, _g).otherwise(F.lit(0.0))).alias("total_invested_amount"),
            F.sum(F.when(_u < 0, _g).otherwise(F.lit(0.0))).alias("total_redeemed_amount"),
            F.sum("units").alias("net_units"),
        )
        .withColumn("gold_batch_id", F.lit(BATCH_ID))
        .withColumn("gold_updated_at", F.current_timestamp())
    )
    agg_investor_summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(AGG_INVESTOR_SUMMARY)

    print(f"agg_txn_daily: {spark.table(AGG_TXN_DAILY).count()} rows")
    print(f"agg_scheme_monthly: {spark.table(AGG_SCHEME_MONTHLY).count()} rows")
    print(f"agg_investor_summary: {spark.table(AGG_INVESTOR_SUMMARY).count()} rows")

run_with_alert(step_build_aggregates, "build_aggregates")
