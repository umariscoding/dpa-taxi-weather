"""
Make the "normal" table from part 1: how many trips does a zone usually have
in one hour, for each weekday and hour of the day?

Input:  data/parquet/trips_clean  (part 1, July 2023 to December 2025)
Output: data/parquet/baseline_normal  (about 44 thousand rows)
        PULocationID, dow (1 = Sunday ... 7 = Saturday), hour, avg_trips_hour, avg_fare

avg_trips_hour = all trips of that zone, weekday and hour, divided by the number of
such weekdays in part 1. Hours without a trip count as 0 (that is why we divide by
the number of days and do not take an average of the days that have trips).

Run inside docker, from the project folder (part 1 must be finished):
  docker compose -f part2/compose.yaml run --rm --no-deps jupyter python part2/src/make_baseline.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.master("local[*]").appName("baseline")
    .config("spark.driver.memory", "4g")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

trips = spark.read.parquet("data/parquet/trips_clean")
trips = trips.withColumn("dow", F.dayofweek("pickup_date")).withColumn("hour", F.hour("pickup_ts"))

# how many Mondays, Tuesdays ... are in the data
days = trips.select("pickup_date", "dow").distinct().groupBy("dow").agg(F.count("*").alias("n_days"))

baseline = (
    trips.groupBy("PULocationID", "dow", "hour")
    .agg(F.count("*").alias("n_trips"), F.avg("fare_amount").alias("avg_fare"))
    .join(days, "dow")
    .select(
        "PULocationID", "dow", "hour",
        (F.col("n_trips") / F.col("n_days")).alias("avg_trips_hour"),
        "avg_fare",
    )
)
baseline.write.mode("overwrite").parquet("data/parquet/baseline_normal")

result = spark.read.parquet("data/parquet/baseline_normal")
print("baseline rows:", result.count())
result.where((F.col("PULocationID") == 161) & (F.col("dow") == 2)).orderBy("hour").show(24)
