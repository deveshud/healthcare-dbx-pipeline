from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window


@dp.materialized_view(name="agg_monthly_cost", comment="Encounter count and cost per month")
def agg_monthly_cost():
    f = spark.read.table("fact_encounter")
    d = spark.read.table("dim_date")
    return (
        f.join(d, "date_key")
        .groupBy("month_start")
        .agg(
            F.count("*").alias("encounters"),
            F.sum("total_claim_cost").alias("total_cost"),
            F.sum("payer_coverage").alias("payer_paid"),
            F.sum("patient_cost").alias("patient_paid"),
        )
    )


@dp.materialized_view(name="agg_cost_by_payer_county", comment="Cost per year, payer and patient county (county as of the encounter date)")
def agg_cost_by_payer_county():
    f = spark.read.table("fact_encounter")
    d = spark.read.table("dim_date").select("date_key", "year")
    p = spark.read.table("dim_patient").select("patient_sk", "county")
    py = spark.read.table("dim_payer").select("payer_sk", F.col("name").alias("payer"))
    return (
        f.join(d, "date_key").join(p, "patient_sk").join(py, "payer_sk")
        .groupBy("year", "payer", "county")
        .agg(F.count("*").alias("encounters"), F.sum("total_claim_cost").alias("total_cost"))
    )


@dp.materialized_view(name="agg_readmissions_30d", comment="Inpatient admissions and 30-day readmission rate per year")
def agg_readmissions_30d():
    f = spark.read.table("fact_encounter").where("encounterclass = 'inpatient'")
    p = spark.read.table("dim_patient").select("patient_sk", "patient_id")
    w = Window.partitionBy("patient_id").orderBy("start")
    admissions = (
        f.join(p, "patient_sk")
        .withColumn("next_start", F.lead("start").over(w))
        .withColumn(
            "readmitted_30d",
            F.col("next_start").isNotNull() & (F.datediff("next_start", "stop") <= 30),
        )
    )
    return (
        admissions.groupBy(F.year("start").alias("year"))
        .agg(
            F.count("*").alias("admissions"),
            F.sum(F.col("readmitted_30d").cast("int")).alias("readmissions"),
        )
        .withColumn("readmission_rate", F.round(F.col("readmissions") / F.col("admissions"), 4))
    )