from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(name="dim_date", comment="Calendar dimension, one row per day 1900-01-01 to 2030-12-31")
def dim_date():
    days = spark.sql(
        "SELECT explode(sequence(DATE'1900-01-01', DATE'2030-12-31', INTERVAL 1 DAY)) AS date"
    )
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.date_trunc("month", "date").cast("date").alias("month_start"),
        F.dayofmonth("date").alias("day"),
        F.dayofweek("date").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )