# Databricks notebook source
# Silver layer: one generic engine for every source. Streams new bronze
# commits, applies config-driven clean rules, dedupes on the merge keys,
# and MERGEs into silver. The federated source is batch-merged instead,
# because its bronze table is maintained by MERGE and Delta streams
# require append-only sources.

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

def flatten_fhir(df):
    # entry landed as a JSON string, parse just the fields we need, then explode
    entry_schema = "array<struct<resource:struct<id:string,resourceType:string>>>"
    return (df.withColumn("entry", F.from_json("entry", entry_schema))
              .withColumn("entry", F.explode("entry"))
              .select(F.col("entry.resource.id").alias("resource_id"),
                      F.col("entry.resource.resourceType").alias("resource_type"),
                      "_loaded_at"))

custom_steps = {"flatten_fhir": flatten_fhir}

def clean_up(df, rules):
    # order matters: cast, then standardize, then filter, rename last
    for col, typ in rules.get("casts", {}).items():
        df = df.withColumn(col, F.col(col).cast(typ))
    for col in rules.get("tidy_text", []):
        df = df.withColumn(col, F.upper(F.trim(F.col(col))))
    for col in rules.get("must_have", []):
        df = df.filter(F.col(col).isNotNull())
    for old, new in rules.get("renames", {}).items():
        df = df.withColumnRenamed(old, new)
    return df

def refine(src):
    name = src["name"]
    tgt = f"{catalog}.silver.{name}"
    rules = src.get("clean_rules", {})
    # keys in config use source names; after renames they may differ, so map them
    merge_keys = [rules.get("renames", {}).get(k, k) for k in src["keys"]]

    def upsert(batch, _):
        df = batch
        if "custom_step" in src:
            df = custom_steps[src["custom_step"]](df)
        df = clean_up(df, rules)
        # dedupe AFTER custom step and renames, so keys like resource_id exist by now
        df = df.dropDuplicates(merge_keys)
        if not spark.catalog.tableExists(tgt):
            df.write.saveAsTable(tgt)
            return
        df.createOrReplaceTempView(f"new_{name}")
        on = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)
        batch.sparkSession.sql(f"""MERGE INTO {tgt} t USING new_{name} s ON {on}
                                   WHEN MATCHED THEN UPDATE SET *
                                   WHEN NOT MATCHED THEN INSERT *""")

    if src["type"] == "federated":
        # bronze for this source is maintained by MERGE, which streams can't read;
        # it's a small dimension table, so a batch merge is simpler and idempotent
        upsert(spark.table(f"{catalog}.bronze.{name}_raw"), None)
        log_run("silver", name, spark.table(tgt).count())
        return

    # reading a Delta table as a stream means each run only sees new bronze commits
    (spark.readStream.table(f"{catalog}.bronze.{name}_raw")
        .writeStream.foreachBatch(upsert)
        .option("checkpointLocation", f"{landing}/_checkpoints/silver_{name}")
        .trigger(availableNow=True).start().awaitTermination())
    log_run("silver", name, spark.table(tgt).count())

# per-source isolation, same pattern as bronze
failures = []
for src in cfg["sources"]:
    try:
        refine(src)
    except Exception as e:
        failures.append(src["name"])
        log_run("silver_FAILED", src["name"], -1)
        print(f"FAILED {src['name']}: {e}")

if failures:
    raise Exception(f"silver completed with failures: {failures}")
