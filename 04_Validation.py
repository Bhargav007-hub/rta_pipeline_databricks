# Databricks notebook source
import json, os
from pyspark.sql import functions as F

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

# COMMAND ----------

bronze_cams = spark.table(cfg["tables"]["bronze_cams"]).count()
bronze_kfin = spark.table(cfg["tables"]["bronze_kfin"]).count()
silver_df   = spark.table(cfg["tables"]["silver_transactions"])
fact_df     = spark.table(cfg["tables"]["gold_fact_transaction"])

silver_cnt = silver_df.count()
fact_cnt   = fact_df.count()

# 1. Duplicate checks
assert silver_cnt == silver_df.select("record_id").distinct().count(), "FAIL: Duplicates in Silver!"
assert fact_cnt == fact_df.select("record_id").distinct().count(), "FAIL: Duplicates in Fact!"

# 2. Silver -> Gold count & financial reconciliation
assert silver_cnt == fact_cnt, f"FAIL: Silver ({silver_cnt}) != Fact ({fact_cnt})"

s_totals = silver_df.agg(F.sum("gross_amount").alias("g"), F.sum("net_amount").alias("n")).first()
f_totals = fact_df.agg(F.sum("gross_amount").alias("g"), F.sum("net_amount").alias("n")).first()
assert round(float(s_totals["g"]), 2) == round(float(f_totals["g"]), 2), "FAIL: Gross amount mismatch!"
assert round(float(s_totals["n"]), 2) == round(float(f_totals["n"]), 2), "FAIL: Net amount mismatch!"

# 3. Dimension uniqueness
for tbl, pk in [
    (cfg["tables"]["gold_dim_date"], "date_key"),
    (cfg["tables"]["gold_dim_rta"], "rta_key"),
    (cfg["tables"]["gold_dim_investor"], "investor_key"),
    (cfg["tables"]["gold_dim_scheme"], "scheme_key"),
    (cfg["tables"]["gold_dim_folio"], "folio_key"),
]:
    d = spark.table(tbl)
    assert d.count() == d.select(pk).distinct().count(), f"FAIL: Duplicate keys in {tbl}"

# 4. Fact FK integrity
for fk_col, dim_tbl, dim_pk in [
    ("date_key", cfg["tables"]["gold_dim_date"], "date_key"),
    ("rta_key", cfg["tables"]["gold_dim_rta"], "rta_key"),
    ("investor_key", cfg["tables"]["gold_dim_investor"], "investor_key"),
    ("scheme_key", cfg["tables"]["gold_dim_scheme"], "scheme_key"),
    ("folio_key", cfg["tables"]["gold_dim_folio"], "folio_key"),
]:
    dim = spark.table(dim_tbl).alias("d")
    orphans = fact_df.alias("f").join(dim, F.col("f." + fk_col) == F.col("d." + dim_pk), "left_anti").count()
    assert orphans == 0, f"FAIL: {orphans} orphan rows for {fk_col}"

# 5. Aggregate tables reconciliation (counts & amounts must match fact)
agg_daily_df   = spark.table(cfg["tables"]["gold_agg_txn_daily"])
agg_scheme_df  = spark.table(cfg["tables"]["gold_agg_scheme_monthly"])
agg_inv_df     = spark.table(cfg["tables"]["gold_agg_investor_summary"])

assert (agg_daily_df.agg(F.sum("txn_count").alias("c")).first()["c"] or 0) == fact_cnt, "FAIL: agg_txn_daily txn count mismatch!"
assert (agg_scheme_df.agg(F.sum("txn_count").alias("c")).first()["c"] or 0) == fact_cnt, "FAIL: agg_scheme_monthly txn count mismatch!"
assert (agg_inv_df.agg(F.sum("txn_count").alias("c")).first()["c"] or 0) == fact_cnt, "FAIL: agg_investor_summary txn count mismatch!"
a_gross = agg_daily_df.agg(F.sum("total_gross_amount").alias("g")).first()["g"]
assert round(float(a_gross or 0), 2) == round(float(f_totals["g"] or 0), 2), "FAIL: agg_txn_daily gross amount mismatch!"
assert agg_inv_df.select("investor_key").distinct().count() == fact_df.select("investor_key").distinct().count(), "FAIL: agg_investor_summary investor mismatch!"

# 6. File tracker idempotency (no file+fingerprint succeeded twice)
tracker_df = spark.table(cfg["tables"]["file_tracker"]).filter("processing_status = 'SUCCESS'")
dup_files = tracker_df.groupBy("source_name", "file_path", "file_fingerprint").count().filter("count > 1").count()
assert dup_files == 0, f"FAIL: {dup_files} file(s) processed more than once!"

# 7. Pipeline logs check (all layers have at least one SUCCESS run)
logs_df = spark.table(cfg["tables"]["pipeline_logs"]).filter("status = 'SUCCESS'")
logged_layers = {r["layer_name"] for r in logs_df.select("layer_name").distinct().collect()}
for req_layer in ("BRONZE", "SILVER", "GOLD"):
    assert req_layer in logged_layers, f"FAIL: Missing SUCCESS log for {req_layer}"

print("ALL VALIDATION CHECKS PASSED!")
print(f"Bronze CAMS: {bronze_cams} | Bronze KFIN: {bronze_kfin}")
print(f"Silver: {silver_cnt} | Gold Fact: {fact_cnt}")
print(f"Gross Total: {f_totals['g']} | Net Total: {f_totals['n']}")
print(f"Agg rows -> daily: {agg_daily_df.count()} | scheme_monthly: {agg_scheme_df.count()} | investor_summary: {agg_inv_df.count()}")

# COMMAND ----------

display(spark.sql(f"""
SELECT source_name, processing_status, COUNT(*) AS files, SUM(records_read) AS total_rows
FROM {cfg["tables"]["file_tracker"]}
GROUP BY source_name, processing_status
"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT layer_name, source_name, status, records_read, records_inserted, records_rejected
FROM {cfg["tables"]["pipeline_logs"]}
ORDER BY start_time DESC
LIMIT 20
"""))

# COMMAND ----------

display(spark.sql(f"""
SELECT layer_name, error_type, COUNT(*) AS error_cnt
FROM {cfg["tables"]["error_records"]}
GROUP BY layer_name, error_type
"""))
