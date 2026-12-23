# Databricks notebook source
import json, os
from pyspark.sql import functions as F
from pyspark.sql.window import Window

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

# COMMAND ----------

# Test 1: String trim & uppercase standardization
df_t1 = spark.createDataFrame([("1", "  cams  "), ("2", " kfin ")], ["id", "rta"])
res_t1 = df_t1.withColumn("rta", F.upper(F.trim("rta"))).collect()
assert res_t1[0]["rta"] == "CAMS" and res_t1[1]["rta"] == "KFIN"
print("[PASS] Test 1: String trim & uppercase")

# Test 2: Date & decimal casting (positive & negative)
df_t2 = spark.createDataFrame([("2026-11-01", "100.50"), ("bad-date", "abc")], ["dt", "amt"])
res_t2 = df_t2.select(
    F.expr("try_to_date(dt)").alias("d"),
    F.expr("try_cast(amt as decimal(18,2))").alias("a"),
).collect()
assert res_t2[0]["d"] is not None and float(res_t2[0]["a"]) == 100.50
assert res_t2[1]["d"] is None and res_t2[1]["a"] is None
print("[PASS] Test 2: Date & decimal casting")

# Test 3: Deduplication keeps latest source_record_version
df_t3 = spark.createDataFrame([("R1", 1, "PENDING"), ("R1", 2, "SUCCESS")], ["record_id", "ver", "status"])
w = Window.partitionBy("record_id").orderBy(F.col("ver").desc())
top = df_t3.withColumn("rn", F.row_number().over(w)).filter("rn = 1").first()
assert top["status"] == "SUCCESS"
print("[PASS] Test 3: Deduplication keeps latest version")

# Test 4: Silver & Gold Fact zero duplicates + volume archival check
silver_df = spark.table(cfg["tables"]["silver_transactions"])
fact_df   = spark.table(cfg["tables"]["gold_fact_transaction"])
assert silver_df.count() == silver_df.select("record_id").distinct().count(), "Duplicates in Silver!"
assert fact_df.count() == fact_df.select("record_id").distinct().count(), "Duplicates in Fact!"

# Verify archive volume has files after Bronze runs
arch_cams = [f for f in dbutils.fs.ls(f"{cfg['volumes']['archive']}/CAMS") if not f.isDir()]
arch_kfin = [f for f in dbutils.fs.ls(f"{cfg['volumes']['archive']}/KFIN") if not f.isDir()]
assert len(arch_cams) > 0 and len(arch_kfin) > 0, "No archived files found!"
print(f"[PASS] Test 4: Zero duplicates & archived files verified (CAMS={len(arch_cams)}, KFIN={len(arch_kfin)})")

# Test 5: Gold aggregate tables reconcile with fact
agg_daily_df  = spark.table(cfg["tables"]["gold_agg_txn_daily"])
agg_scheme_df = spark.table(cfg["tables"]["gold_agg_scheme_monthly"])
agg_inv_df    = spark.table(cfg["tables"]["gold_agg_investor_summary"])
assert (agg_daily_df.agg(F.sum("txn_count").alias("c")).first()["c"] or 0) == fact_df.count(), "agg_txn_daily count mismatch!"
assert (agg_scheme_df.agg(F.sum("txn_count").alias("c")).first()["c"] or 0) == fact_df.count(), "agg_scheme_monthly count mismatch!"
assert (agg_inv_df.agg(F.sum("txn_count").alias("c")).first()["c"] or 0) == fact_df.count(), "agg_investor_summary count mismatch!"
print(f"[PASS] Test 5: Gold aggregates reconcile with fact ({fact_df.count()} txns)")

print("\nALL UNIT TESTS PASSED!")
