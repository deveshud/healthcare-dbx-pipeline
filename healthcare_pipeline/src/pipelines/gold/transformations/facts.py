from pyspark import pipelines as dp
from pyspark.sql import functions as F


def add_dim_key(fact, dim_name, fact_column, event_date_column):
    """Point-in-time join: attach the <dim>_sk of the version valid on the event date."""
    dim = spark.read.table(f"dim_{dim_name}").select(
        F.col(f"{dim_name}_sk"),
        F.col(f"{dim_name}_id").alias("_dim_id"),
        F.col("valid_from").alias("_from"),
        F.col("valid_to").alias("_to"),
    )
    joined = fact.join(
        dim,
        (F.col(fact_column) == F.col("_dim_id"))
        & (F.col(event_date_column) >= F.col("_from"))
        & (F.col(event_date_column) < F.col("_to")),
        "left",
    )
    return joined.drop("_dim_id", "_from", "_to")


@dp.materialized_view(name="fact_encounter", comment="One row per encounter, linked to the dimension versions valid on the encounter date")
def fact_encounter():
    e = spark.read.table("silver.encounters").withColumn("event_date", F.to_date("start"))
    e = add_dim_key(e, "patient", "patient", "event_date")
    e = add_dim_key(e, "provider", "provider", "event_date")
    e = add_dim_key(e, "organization", "organization", "event_date")
    e = add_dim_key(e, "payer", "payer", "event_date")
    return e.select(
        F.col("id").alias("encounter_id"),
        F.date_format("event_date", "yyyyMMdd").cast("int").alias("date_key"),
        "patient_sk", "provider_sk", "organization_sk", "payer_sk",
        "encounterclass", "code", "description", "reasoncode", "reasondescription",
        "start", "stop",
        ((F.unix_timestamp("stop") - F.unix_timestamp("start")) / 60).cast("int").alias("duration_minutes"),
        "base_encounter_cost", "total_claim_cost", "payer_coverage",
        (F.col("total_claim_cost") - F.col("payer_coverage")).alias("patient_cost"),
    )


@dp.materialized_view(name="fact_claim_line", comment="One row per claim transaction line, linked to the dimension versions valid on the service date")
def fact_claim_line():
    t = spark.read.table("silver.claims_transactions").withColumn("event_date", F.to_date("fromdate"))
    t = add_dim_key(t, "patient", "patientid", "event_date")
    t = add_dim_key(t, "provider", "providerid", "event_date")
    return t.select(
        F.col("id").alias("transaction_id"),
        F.col("claimid").alias("claim_id"),
        F.col("chargeid").alias("charge_id"),
        F.date_format("event_date", "yyyyMMdd").cast("int").alias("date_key"),
        "patient_sk", "provider_sk",
        "type", "method", "procedurecode", "units", "unitamount",
        "amount", "payments", "adjustments", "transfers", "outstanding",
    )