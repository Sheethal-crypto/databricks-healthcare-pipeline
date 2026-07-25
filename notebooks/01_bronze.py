# Databricks notebook source
# Bronze layer: land all sources raw, incrementally, driven by config.
# Files come in via Auto Loader (checkpointed), the SQL Server source via
# Lakehouse Federation with a high-watermark MERGE.

import json
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "healthcare")
catalog = dbutils.widgets.get("catalog")
landing = f"/Volumes/{catalog}/bronze/landing"
cfg = json.loads(dbutils.fs.head(f"/Volumes/{catalog}/ops/config/sources.json"))

def log_run(layer, source, rows):
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.ops.run_log
                  (run_ts TIMESTAMP, layer STRING, source STRING, rows_written LONG)""")
    spark.sql(f"INSERT INTO {catalog}.ops.run_log VALUES (current_timestamp(), '{layer}', '{source}', {rows})")

def land_files(src):
    # Auto Loader remembers which files it has seen, so reruns only pick up new ones
    tgt = f"{catalog}.bronze.{src['name']}_raw"
    reader = (spark.readStream.format("cloudFiles")
              .option("cloudFiles.format", src["format"])
              .option("cloudFiles.schemaLocation", f"{landing}/_schemas/{src['name']}"))
    for k, v in src.get("reader_options", {}).items():
        reader = reader.option(k, v)
    q = (reader.load(f"{landing}/{src['folder']}")
         .withColumn("_loaded_at", F.current_timestamp())
         .withColumn("_source_file", F.col("_metadata.file_path"))
         .writeStream
         .option("checkpointLocation", f"{landing}/_checkpoints/bronze_{src['name']}")
         .trigger(availableNow=True)
         .toTable(tgt))
    q.awaitTermination()
    log_run("bronze", src["name"], spark.table(tgt).count())

def pull_new_rows(src):
    # watermark pattern: only fetch rows newer than what bronze already has
    tgt = f"{catalog}.bronze.{src['name']}_raw"
    wm_col, keys = src["watermark_col"], src["keys"]
    if not spark.catalog.tableExists(tgt):
        spark.sql(f"CREATE TABLE {tgt} AS SELECT *, current_timestamp() AS _loaded_at FROM {src['foreign_table']}")
    else:
        wm = spark.sql(f"SELECT coalesce(max({wm_col}), '1900-01-01') FROM {tgt}").first()[0]
        on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
        spark.sql(f"""MERGE INTO {tgt} t
                      USING (SELECT *, current_timestamp() AS _loaded_at
                             FROM {src['foreign_table']} WHERE {wm_col} > '{wm}') s
                      ON {on}
                      WHEN MATCHED THEN UPDATE SET *
                      WHEN NOT MATCHED THEN INSERT *""")
    log_run("bronze", src["name"], spark.table(tgt).count())

loaders = {"file": land_files, "federated": pull_new_rows}

# per-source isolation: one bad source doesn't block the others,
# failures are logged to run_log, and the task still fails at the end
# so job alerting fires
failures = []
for src in cfg["sources"]:
    try:
        loaders[src["type"]](src)
    except Exception as e:
        failures.append(src["name"])
        log_run("bronze_FAILED", src["name"], -1)
        print(f"FAILED {src['name']}: {e}")

if failures:
    raise Exception(f"bronze completed with failures: {failures}")
