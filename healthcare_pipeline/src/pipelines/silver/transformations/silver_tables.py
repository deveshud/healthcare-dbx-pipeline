from pyspark import pipelines as dp
from pyspark.sql import functions as F
from config import SILVER_TABLES

BRONZE_AUDIT = {"file_name", "file_path", "file_size", "modified_at", "ingested_at", "_rescued_data"}


def build_silver_table(name, cfg):
    """Declare typed view -> clean view -> AUTO CDC target + quarantine for one table."""

    # --- typed view: Bronze STRING -> contract types ---
    @dp.temporary_view(name=f"{name}_typed")
    def typed():
        df = spark.readStream.table(f"bronze.{name}_csv")
        null_values = cfg.get("null_values", {})
        columns = []
        for c in df.columns:
            if c in BRONZE_AUDIT:
                continue
            col_name = c.lower()
            value = f"nullif(trim(`{c}`), '')"
            if col_name in null_values:
                value = f"nullif({value}, '{null_values[col_name]}')"
            sql_type = cfg["types"].get(col_name)
            if sql_type:
                value = f"try_cast({value} AS {sql_type})"
            columns.append(F.expr(value).alias(col_name))
        columns.append(F.col("file_name").alias("source_file"))
        columns.append(F.col("ingested_at"))
        df = df.select(*columns)
        if cfg["keys"] is None:
            business = [c for c in df.columns if c not in ("source_file", "ingested_at")]
            df = df.withColumn("row_hash", F.sha2(F.to_json(F.struct(*business)), 256))
        return df

    # --- clean view: drop rows that break a rule ---
    @dp.temporary_view(name=f"{name}_clean")
    @dp.expect_all_or_drop(cfg["rules"])
    def clean():
        df = spark.readStream.table(f"{name}_typed")
        if cfg["keys"] is None:
            df = df.dropDuplicates(["row_hash"])
        return df

    # --- target: latest row per key (SCD1) ---
    dp.create_streaming_table(
        name=name,
        comment=f"Silver {name}: typed, validated, one row per key (SCD1)",
    )
    dp.create_auto_cdc_flow(
        target=name,
        source=f"{name}_clean",
        keys=cfg["keys"] or ["row_hash"],
        sequence_by=F.struct(*cfg["sequence_by"]),
        stored_as_scd_type=cfg.get("scd_type", 1),
        track_history_column_list=cfg.get("history_columns"),
    )

    # --- quarantine: same rules, inverted ---
    all_ok = " AND ".join(f"coalesce({rule}, false)" for rule in cfg["rules"].values())
    failed = ", ".join(
        f"CASE WHEN NOT coalesce({rule}, false) THEN '{rule_name}' END"
        for rule_name, rule in cfg["rules"].items()
    )

    @dp.table(name=f"{name}_quarantine", comment=f"{name} rows that failed a Silver rule")
    def quarantine():
        return (
            spark.readStream.table(f"{name}_typed")
            .where(f"NOT ({all_ok})")
            .withColumn("failed_rules", F.expr(f"filter(array({failed}), x -> x IS NOT NULL)"))
        )


for table_name, table_cfg in SILVER_TABLES.items():
    build_silver_table(table_name, table_cfg)