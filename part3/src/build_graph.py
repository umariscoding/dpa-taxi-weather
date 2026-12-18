import sys
from pathlib import Path
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parent))
from graph_common import GRAPH, PARQUET, get_spark

spark = get_spark("build_graph")

trips = spark.read.parquet(str(PARQUET / "trips_clean"))
zones = spark.read.parquet(str(PARQUET / "zones"))
weather = spark.read.parquet(str(PARQUET / "weather_clean"))

# 1. which days are snow days and which are normal days (same definitions as part 1)
days = weather.select(
    "date",
    F.when(F.col("snow_mm") > 0, "snow")
    .when((F.col("prcp_mm") < 1) & (F.col("tmax_c") >= 5) & (F.col("tmax_c") < 25), "normal")
    .otherwise("other")
    .alias("period"),
)
periods = days.groupBy("period").agg(F.count("*").alias("n_days"))
periods = periods.unionByName(
    days.agg(F.count("*").alias("n_days")).select(F.lit("all").alias("period"), "n_days")
)
periods.write.mode("overwrite").parquet(str(GRAPH / "periods"))
print("days per period:")
periods.orderBy("period").show()

# 2. edges: one row per (pick up zone, drop off zone, period)
# we keep sums and not averages, so two edges can be added up exactly when the cleaning merges zones
edges_by_period = (
    trips.join(days, trips["pickup_date"] == days["date"])
    .groupBy(F.col("PULocationID").alias("src"), F.col("DOLocationID").alias("dst"), "period")
    .agg(
        F.count("*").alias("trips"),
        F.sum("trip_distance").alias("sum_distance"),
        F.sum("duration_min").alias("sum_duration_min"),
        F.sum("fare_amount").alias("sum_fare"),
    )
    .cache()
)
sum_cols = ["trips", "sum_distance", "sum_duration_min", "sum_fare"]

edges_all = edges_by_period.groupBy("src", "dst").agg(*[F.sum(c).alias(c) for c in sum_cols])
edges_snow = edges_by_period.where("period = 'snow'").drop("period")
edges_normal = edges_by_period.where("period = 'normal'").drop("period")

for name, table in [("edges_all", edges_all), ("edges_snow", edges_snow), ("edges_normal", edges_normal)]:
    table.write.mode("overwrite").parquet(str(GRAPH / name))

# 3. vertices: one row per zone, with the zone lookup columns as they are (also the bad values,
# notebook 1 cleans them) and how many trips start, end and stay in the zone
trips_out = edges_all.groupBy("src").agg(F.sum("trips").alias("trips_out")).withColumnRenamed("src", "id")
trips_in = edges_all.groupBy("dst").agg(F.sum("trips").alias("trips_in")).withColumnRenamed("dst", "id")
trips_self = edges_all.where("src = dst").select(F.col("src").alias("id"), F.col("trips").alias("self_trips"))

vertices = (
    zones.select(
        F.col("LocationID").alias("id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
        "service_zone",
    )
    .join(trips_out, "id", "left")
    .join(trips_in, "id", "left")
    .join(trips_self, "id", "left")
    .na.fill(0, ["trips_out", "trips_in", "self_trips"])
)
vertices.write.mode("overwrite").parquet(str(GRAPH / "vertices_raw"))

# 4. check that no trips got lost
n_trips = trips.count()
total_edge_trips = edges_all.agg(F.sum("trips")).first()[0]
print(f"trips in trips_clean       : {n_trips:,}")
print(f"trips on the edges (all)   : {total_edge_trips:,}  ({'same' if n_trips == total_edge_trips else 'DIFFERENT'})")
print(f"vertices                   : {vertices.count()}")
print(f"edges (all / snow / normal): {edges_all.count():,} / {edges_snow.count():,} / {edges_normal.count():,}")
assert n_trips == total_edge_trips, "some trips got lost when we built the edges"
print("graph tables written to", GRAPH)
