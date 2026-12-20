# Databricks notebook source
# MAGIC %md
# MAGIC # 10 · Chunking analysis – dataset profiling (spec Day 1 deliverable)
# MAGIC
# MAGIC Profiles the 18 Synthea CSVs in `raw.source`: the facts the chunking design (`11_data_chunking`) is based on.
# MAGIC
# MAGIC **Findings (dev run, Dec 2026)**
# MAGIC * 18 files, ~2.17 M rows, ~660 MB. Largest: `claims_transactions` (831 K rows, 374 MB), `observations` (739 K).
# MAGIC * 1,183 patients, all in **Massachusetts**, 14 counties → row-level security should filter on `COUNTY`, not `STATE`.
# MAGIC * Encounters span **1913 → 2022**; 40/60/80 % percentiles ≈ 2011-10, 2015-11, 2019-07 → chunk cut dates.
# MAGIC * Every event file links to `encounters` in one hop (`ENCOUNTER`, or `APPOINTMENTID` for claims and claim lines). **No orphans.**
# MAGIC * `observations` has 31,821 rows with no encounter → chunked by their own `DATE`.
# MAGIC * Many event files have **no key column**; `imaging_studies.Id` is the study (699), the row key is `Id + INSTANCE_UID`.
# MAGIC * Source already contains **exact duplicate rows**: observations ≈ 24 K, procedures 3, medications 2 → Silver must dedupe.
# MAGIC * `ZIP` is 5-char text (`02468`); type inference turns it into `2468` → Bronze keeps every column as **STRING**.
# MAGIC * Dates come as `yyyy-MM-dd` and ISO timestamps with `Z`.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_healthcare")
catalog = dbutils.widgets.get("catalog")
SOURCE  = f"/Volumes/{catalog}/raw/source"

from pyspark.sql import functions as F

def read_source(entity):
    return spark.read.option("header", True).option("inferSchema", False).option("escape", '"').csv(f"{SOURCE}/{entity}.csv")

# COMMAND ----------

# MAGIC %md ## 1 · File inventory, row and column counts

# COMMAND ----------

rows = []
for f in sorted(dbutils.fs.ls(SOURCE), key=lambda x: x.name):
    if not f.name.endswith(".csv"):
        continue
    entity = f.name[:-4]
    df = read_source(entity)
    rows.append((entity, f.name, round(f.size / 1e6, 1), df.count(), len(df.columns), ",".join(df.columns)))

display(spark.createDataFrame(rows, "entity string, file_name string, size_mb double, row_count bigint, column_count int, columns string"))

# COMMAND ----------

# MAGIC %md ## 2 · Encounter dates → where to cut the chunks

# COMMAND ----------

enc = read_source("encounters").withColumn("start_ts", F.to_timestamp("START"))
display(enc.select(F.min("start_ts").alias("first"), F.max("start_ts").alias("last"),
                   F.percentile_approx("start_ts", [0.4, 0.6, 0.8]).alias("p40_p60_p80")))
display(enc.groupBy((F.floor(F.year("start_ts") / 5) * 5).alias("five_year_bucket")).count().orderBy("five_year_bucket"))

# COMMAND ----------

# MAGIC %md ## 3 · Link integrity: does every event row point to an existing encounter?

# COMMAND ----------

links = {"allergies": "ENCOUNTER", "careplans": "ENCOUNTER", "conditions": "ENCOUNTER", "devices": "ENCOUNTER",
         "imaging_studies": "ENCOUNTER", "immunizations": "ENCOUNTER", "medications": "ENCOUNTER",
         "observations": "ENCOUNTER", "procedures": "ENCOUNTER", "supplies": "ENCOUNTER",
         "claims": "APPOINTMENTID", "claims_transactions": "APPOINTMENTID"}
enc_ids = enc.select(F.col("Id").alias("_enc"))
out = []
for entity, col in links.items():
    df = read_source(entity).join(enc_ids, F.col(col) == F.col("_enc"), "left")
    r = df.agg(F.count("*").alias("n"),
               F.sum(F.col(col).isNull().cast("int")).alias("null_link"),
               F.sum((F.col(col).isNotNull() & F.col("_enc").isNull()).cast("int")).alias("orphan")).first()
    out.append((entity, col, r["n"], r["null_link"], r["orphan"]))
display(spark.createDataFrame(out, "entity string, link_column string, rows bigint, null_link bigint, orphan bigint"))

# COMMAND ----------

# MAGIC %md ## 4 · Keys and duplicates

# COMMAND ----------

keys = {"encounters": ["Id"], "claims": ["Id"], "claims_transactions": ["ID"], "careplans": ["Id"],
        "imaging_studies": ["Id", "INSTANCE_UID"], "patients": ["Id"], "providers": ["Id"],
        "organizations": ["Id"], "payers": ["Id"]}
out = []
for entity in sorted(links.keys() | keys.keys() | {"payer_transitions"}):
    df = read_source(entity)
    n = df.count()
    exact_dups = n - df.distinct().count()
    key_unique = (df.select(*keys[entity]).distinct().count() == n) if entity in keys else None
    out.append((entity, n, exact_dups, ",".join(keys.get(entity, [])) or None, key_unique))
display(spark.createDataFrame(out, "entity string, rows bigint, exact_duplicate_rows bigint, key string, key_unique boolean"))

# COMMAND ----------

# MAGIC %md ## 5 · Why Bronze keeps STRING: inferred types change values

# COMMAND ----------

inferred = spark.read.option("header", True).option("inferSchema", True).csv(f"{SOURCE}/patients.csv")
display(read_source("patients").select("Id", F.col("ZIP").alias("zip_as_string")).limit(5)
        .join(inferred.select("Id", F.col("ZIP").alias("zip_inferred")), "Id"))

# COMMAND ----------

# MAGIC %md ## 6 · Patients: geography for row-level security

# COMMAND ----------

display(read_source("patients").groupBy("STATE", "COUNTY").count().orderBy(F.desc("count")))
