# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
import json, os, io, zipfile, uuid
from datetime import datetime, timezone
from pyspark.sql import types as T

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
                return json.load(f)
    raise FileNotFoundError(f"Config for env='{env}' not found.")

cfg = load_config(ENV)
ZIP_VOL        = cfg["volumes"]["zip_landing"]
SOURCE_VOL     = cfg["volumes"]["source"]
ARCHIVE_VOL    = cfg["volumes"]["archive"]
QUARANTINE_VOL = cfg["volumes"]["quarantine"]
ERROR_TABLE    = cfg["tables"]["error_records"]

RUN_ID   = str(uuid.uuid4())
BATCH_ID = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S") + "_" + str(uuid.uuid4())[:8]

# COMMAND ----------

allowed_exts = (".csv", ".xlsx", ".xls")
zip_files = [
    f for f in dbutils.fs.ls(ZIP_VOL)
    if not f.isDir() and f.name.lower().endswith(".zip")
]
print(f"Found {len(zip_files)} zip file(s) in {ZIP_VOL}")

for zf_info in sorted(zip_files, key=lambda x: x.name):
    zf_name = zf_info.name
    zf_path = zf_info.path.replace("dbfs:", "")
    now_utc = datetime.now(timezone.utc)
    ts_tag  = now_utc.strftime("%Y%m%d_%H%M%S")

    try:
        bin_row = spark.read.format("binaryFile").load(zf_path).select("content").first()
        extracted_cnt = 0

        with zipfile.ZipFile(io.BytesIO(bin_row["content"]), "r") as zf:
            for member in zf.infolist():
                if member.is_dir():
                    continue
                inner_name = os.path.basename(member.filename.replace("\\", "/"))
                if not inner_name.lower().endswith(allowed_exts):
                    continue

                upper_path = member.filename.replace("\\", "/").upper()
                if "CAMS/" in upper_path and source_param in ("ALL", "CAMS"):
                    target_src = "CAMS"
                elif "KFIN/" in upper_path and source_param in ("ALL", "KFIN"):
                    target_src = "KFIN"
                else:
                    continue

                out_dir = f"{SOURCE_VOL}/{target_src}"
                dbutils.fs.mkdirs(out_dir)
                out_path = f"{out_dir}/{inner_name}"

                with zf.open(member) as src_s, open(out_path, "wb") as dst_s:
                    dst_s.write(src_s.read())
                extracted_cnt += 1
                print(f"  [EXTRACTED] {member.filename} -> {out_path}")

        arch_dir = f"{ARCHIVE_VOL}/zips/{now_utc.strftime('%Y')}/{now_utc.strftime('%m')}"
        dbutils.fs.mkdirs(arch_dir)
        arch_dest = f"{arch_dir}/{ts_tag}_{zf_name}"
        dbutils.fs.mv(zf_path, arch_dest)
        print(f"  [ZIP ARCHIVED] -> {arch_dest} ({extracted_cnt} file(s))")

    except Exception as e:
        print(f"  [ZIP FAILED] {zf_name}: {e}")
        spark.createDataFrame([(
            str(uuid.uuid4()), RUN_ID, BATCH_ID, "ALL", zf_name,
            "UNZIP", type(e).__name__, str(e)[:2000], datetime.now(timezone.utc)
        )], T.StructType([
            T.StructField("error_id", T.StringType()), T.StructField("run_id", T.StringType()),
            T.StructField("batch_id", T.StringType()), T.StructField("source_name", T.StringType()),
            T.StructField("source_file", T.StringType()), T.StructField("layer_name", T.StringType()),
            T.StructField("error_type", T.StringType()), T.StructField("error_message", T.StringType()),
            T.StructField("error_timestamp", T.TimestampType()),
        ])).write.mode("append").saveAsTable(ERROR_TABLE)

        quar_dir = f"{QUARANTINE_VOL}/zips"
        dbutils.fs.mkdirs(quar_dir)
        dbutils.fs.mv(zf_path, f"{quar_dir}/{ts_tag}_{zf_name}")
        print(f"  [ZIP QUARANTINED] -> {quar_dir}/{ts_tag}_{zf_name}")
        raise

