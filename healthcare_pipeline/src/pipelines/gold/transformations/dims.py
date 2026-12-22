from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

DIMENSIONS = {
    "patient": {
        "source": "silver.patients",
        "columns": [
            "birthdate", "deathdate", "ssn", "drivers", "passport",
            "prefix", "first", "last", "suffix", "maiden",
            "marital", "race", "ethnicity", "gender", "birthplace",
            "address", "city", "state", "county", "fips", "zip", "lat", "lon",
            "healthcare_expenses", "healthcare_coverage", "income",
        ],
    },
    "provider": {
        "source": "silver.providers",
        "columns": [
            "organization", "name", "gender", "speciality",
            "address", "city", "state", "zip", "lat", "lon", "utilization",
        ],
    },
    "organization": {
        "source": "silver.organizations",
        "columns": [
            "name", "address", "city", "state", "zip", "lat", "lon",
            "phone", "revenue", "utilization",
        ],
    },
    "payer": {
        "source": "silver.payers",
        "columns": [
            "name", "ownership", "address", "city", "state_headquartered", "zip", "phone",
            "amount_covered", "amount_uncovered", "revenue",
            "covered_encounters", "uncovered_encounters",
            "covered_medications", "uncovered_medications",
            "covered_procedures", "uncovered_procedures",
            "covered_immunizations", "uncovered_immunizations",
            "unique_customers", "qols_avg", "member_months",
        ],
    },
}


def build_dim(name, cfg):
    """Declare one SCD2 dimension as a materialized view over a Silver SCD2 table."""

    @dp.materialized_view(
        name=f"dim_{name}",
        comment=f"{name.capitalize()} dimension (SCD2): one row per version, with valid_from / valid_to for point-in-time joins",
    )
    def dim():
        df = spark.read.table(cfg["source"])

        start = F.col("__START_AT.snapshot_date")
        end = F.col("__END_AT.snapshot_date")
        first_start = F.min(start).over(Window.partitionBy("id"))

        return df.select(
            F.sha2(F.concat_ws("||", F.col("id"), start.cast("string")), 256).alias(f"{name}_sk"),
            F.col("id").alias(f"{name}_id"),
            *cfg["columns"],
            F.when(start == first_start, F.lit("1900-01-01").cast("date")).otherwise(start).alias("valid_from"),
            F.coalesce(end, F.lit("9999-12-31").cast("date")).alias("valid_to"),
            F.col("__END_AT").isNull().alias("is_current"),
        )


for dim_name, dim_cfg in DIMENSIONS.items():
    build_dim(dim_name, dim_cfg)