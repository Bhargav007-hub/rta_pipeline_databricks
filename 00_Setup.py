# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json, os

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
CATALOG = cfg["catalog"]
CONTROL_SCHEMA = cfg["schemas"]["control"]

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS workspace.rta_control.zip_files;

# COMMAND ----------

spark.sql(f"USE CATALOG {CATALOG}")

for schema_name in cfg["schemas"].values():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema_name}")
    print(f"Schema verified: {CATALOG}.{schema_name}")

# COMMAND ----------

# Create sibling Volumes in rta_control (archive, quarantine, config alongside source_files)
for vol_path in cfg["volumes"].values():
    vol_name = vol_path.rstrip("/").split("/")[-1]
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{CONTROL_SCHEMA}.{vol_name}")
    print(f"Volume verified: {CATALOG}.{CONTROL_SCHEMA}.{vol_name}")

for vol_key in ["source", "archive", "quarantine"]:
    base = cfg["volumes"][vol_key]
    for src in ["CAMS", "KFIN"]:
        dbutils.fs.mkdirs(f"{base}/{src}")
print("Source, Archive, and Quarantine folders verified.")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {cfg["tables"]["source_lookup"]} (
    source_name       STRING,
    file_format       STRING,
    source_path       STRING,
    target_table      STRING,
    is_active         BOOLEAN,
    expected_columns  ARRAY<STRING>,
    created_at        TIMESTAMP,
    updated_at        TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {cfg["tables"]["file_tracker"]} (
    source_name        STRING,
    file_name          STRING,
    file_path          STRING,
    file_fingerprint   STRING,
    batch_id           STRING,
    processing_status  STRING,
    records_read       BIGINT,
    processed_at       TIMESTAMP,
    error_message      STRING
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {cfg["tables"]["error_records"]} (
    error_id        STRING,
    run_id          STRING,
    batch_id        STRING,
    source_name     STRING,
    source_file     STRING,
    layer_name      STRING,
    error_type      STRING,
    error_message   STRING,
    error_timestamp TIMESTAMP
) USING DELTA
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {cfg["tables"]["pipeline_logs"]} (
    run_id            STRING,
    batch_id          STRING,
    source_name       STRING,
    layer_name        STRING,
    notebook_name     STRING,
    start_time        TIMESTAMP,
    end_time          TIMESTAMP,
    records_read      BIGINT,
    records_inserted  BIGINT,
    records_updated   BIGINT,
    records_rejected  BIGINT,
    status            STRING,
    error_message     STRING
) USING DELTA
""")

print("Control and Audit tables verified.")

# COMMAND ----------

display(spark.sql(f"SHOW VOLUMES IN {CATALOG}.{CONTROL_SCHEMA}"))
