# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 11 · Data chunking
# MAGIC
# MAGIC Splits the Kaggle CSVs in `raw.source` into **4 time-based chunks** in `raw.staging`, so there is "future" data for later refreshes.
# MAGIC
# MAGIC | Chunk | Encounters starting | Format | Folder |
# MAGIC |---|---|---|---|
# MAGIC | 1 | before 2011-10-01 | CSV  | `chunk_1_csv/<file>/` |
# MAGIC | 2 | 2011-10-01 → 2015-11-01 | CSV  | `chunk_2_csv/<file>/` |
# MAGIC | 3 | 2015-11-01 → 2019-07-01 | JSON | `chunk_3_json/<file>/` |
# MAGIC | 4 | from 2019-07-01 | XML  | `chunk_4_xml/<file>/` |
# MAGIC
# MAGIC Rules
# MAGIC * **encounters** decide the chunk (by `START`). Every file linked to an encounter goes into the same chunk as its encounter.
# MAGIC * Rows without an encounter link (`payer_transitions`, some `observations`) use their own date.
# MAGIC * **Dimension files** (patients, providers, organizations, payers) are written as a **full snapshot in every chunk**, as of the chunk's end date,
# MAGIC   with a `SNAPSHOT_DATE` column. Patients appear once born and `DEATHDATE` appears once it happened, so later chunks contain real changes.
# MAGIC
# MAGIC Re-running rebuilds `raw.staging` with identical output. Cut dates come from the 40/60/80 % percentiles of encounter `START` (see `10_chunking_analysis`).

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_healthcare")
catalog = dbutils.widgets.get("catalog")

SOURCE  = f"/Volumes/{catalog}/raw/source"
STAGING = f"/Volumes/{catalog}/raw/staging"

CUTS           = ["2011-10-01", "2015-11-01", "2019-07-01"]                 # chunk boundaries
SNAPSHOT_DATES = {1: "2011-10-01", 2: "2015-11-01", 3: "2019-07-01", 4: "2022-11-01"}
FORMATS        = {1: "csv", 2: "csv", 3: "json", 4: "xml"}

# file -> (column linking to encounters.Id, the row's own date column)
FACTS = {
    "encounters":          ("Id",            "START"),
    "claims":              ("APPOINTMENTID", "SERVICEDATE"),
    "claims_transactions": ("APPOINTMENTID", "FROMDATE"),
    "allergies":           ("ENCOUNTER",     "START"),
    "careplans":           ("ENCOUNTER",     "START"),
    "conditions":          ("ENCOUNTER",     "START"),
    "devices":             ("ENCOUNTER",     "START"),
    "imaging_studies":     ("ENCOUNTER",     "DATE"),
    "immunizations":       ("ENCOUNTER",     "DATE"),
    "medications":         ("ENCOUNTER",     "START"),
    "observations":        ("ENCOUNTER",     "DATE"),
    "procedures":          ("ENCOUNTER",     "START"),
    "supplies":            ("ENCOUNTER",     "DATE"),
    "payer_transitions":   (None,            "START_DATE"),
}
DIMENSIONS = ["patients", "providers", "organizations", "payers"]

# COMMAND ----------

from pyspark.sql import functions as F

spark.conf.set("spark.sql.session.timeZone", "UTC")

def read_csv(name):
    # all columns as STRING: nothing gets altered (e.g. ZIP leading zeros)
    return spark.read.option("header", True).option("escape", '"').csv(f"{SOURCE}/{name}.csv")

def chunk_of(ts):
    return (F.when(ts.isNull() | (ts < F.lit(CUTS[0]).cast("timestamp")), 1)
             .when(ts < F.lit(CUTS[1]).cast("timestamp"), 2)
             .when(ts < F.lit(CUTS[2]).cast("timestamp"), 3)
             .otherwise(4))

def write(df, name, chunk):
    path = f"{STAGING}/chunk_{chunk}_{FORMATS[chunk]}/{name}"
    writer = df.coalesce(1).write.mode("overwrite")
    if FORMATS[chunk] == "csv":
        writer.option("header", True).option("escape", '"').csv(path)
    elif FORMATS[chunk] == "json":
        writer.json(path)
    else:
        writer.format("xml").option("rootTag", name).option("rowTag", "record").save(path)

# start from an empty staging volume
for f in dbutils.fs.ls(STAGING):
    dbutils.fs.rm(f.path, recurse=True)

# COMMAND ----------

# MAGIC %md ## Fact files: each row follows its encounter

# COMMAND ----------

encounter_chunk = read_csv("encounters").select(
    F.col("Id").alias("enc_id"), chunk_of(F.to_timestamp("START")).alias("enc_chunk"))

summary = []
for name, (link_col, date_col) in FACTS.items():
    df = read_csv(name)
    if link_col:
        df = df.join(encounter_chunk, df[link_col] == encounter_chunk["enc_id"], "left")
    else:
        df = df.withColumn("enc_chunk", F.lit(None).cast("int")).withColumn("enc_id", F.lit(None))
    df = (df.withColumn("chunk", F.coalesce("enc_chunk", chunk_of(F.to_timestamp(date_col))))
            .drop("enc_id", "enc_chunk"))
    for k in (1, 2, 3, 4):
        write(df.where(F.col("chunk") == k).drop("chunk"), name, k)
    counts = {r["chunk"]: r["count"] for r in df.groupBy("chunk").count().collect()}
    summary.append((name, *[counts.get(k, 0) for k in (1, 2, 3, 4)]))
    print(f"{name:22} {counts}")

# COMMAND ----------

# MAGIC %md ## Dimension files: full snapshot per chunk

# COMMAND ----------

dim_counts = {name: [] for name in DIMENSIONS}
for k in (1, 2, 3, 4):
    as_of = SNAPSHOT_DATES[k]
    for name in DIMENSIONS:
        df = read_csv(name)
        if name == "patients":
            df = (df.where(F.to_date("BIRTHDATE") < as_of)                                          # born by then
                    .withColumn("DEATHDATE", F.when(F.to_date("DEATHDATE") < as_of, F.col("DEATHDATE"))))  # death known by then
        df = df.withColumn("SNAPSHOT_DATE", F.lit(as_of))
        write(df, name, k)
        dim_counts[name].append(df.count())

for name in DIMENSIONS:
    summary.append((name, *dim_counts[name]))

# COMMAND ----------

display(spark.createDataFrame(summary, "file string, chunk_1 long, chunk_2 long, chunk_3 long, chunk_4 long"))
