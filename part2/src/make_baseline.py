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
