# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 12 · Release a chunk
# MAGIC
# MAGIC Copies one chunk from `raw.staging` to `raw.landing` (same folder names), simulating a new data drop.
# MAGIC Ingestion only ever reads `raw.landing`. Release chunk 1 for the first load, then 2, 3, 4 as future refreshes.

# COMMAND ----------

dbutils.widgets.text("catalog", "dev_healthcare")
dbutils.widgets.dropdown("chunk", "1", ["1", "2", "3", "4"])

catalog = dbutils.widgets.get("catalog")
chunk   = int(dbutils.widgets.get("chunk"))
folder  = {1: "chunk_1_csv", 2: "chunk_2_csv", 3: "chunk_3_json", 4: "chunk_4_xml"}[chunk]

src = f"/Volumes/{catalog}/raw/staging/{folder}"
dst = f"/Volumes/{catalog}/raw/landing/{folder}"

# COMMAND ----------

for entity in dbutils.fs.ls(src):
    for f in dbutils.fs.ls(entity.path):
        if not f.name.startswith("_"):          # skip Spark marker files (_SUCCESS, _committed_...)
            dbutils.fs.cp(f.path, f"{dst}/{entity.name}{f.name}")
    print("released", entity.name.rstrip("/"))

display(dbutils.fs.ls(dst))
