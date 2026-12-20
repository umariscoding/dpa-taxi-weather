from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# step 1 of part 3: builds the raw graph tables from the part 1 tables.
# the notebooks also import the helpers below (from build_graph import *)

# same package as in the course graph TP
GRAPHFRAMES_PACKAGE = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"

MIN_TRIPS_PER_EDGE = 100      # weak edge threshold
RESET_PROBABILITY = 0.15
PAGERANK_ITERATIONS = 20
EXTERNAL_ZONE_ID = 265
UNKNOWN_ZONE_ID = 264

ROOT = Path(__file__).resolve().parents[2]
PARQUET = ROOT / "data" / "parquet"
GRAPH = PARQUET / "graph"
OUTPUTS = ROOT / "part3" / "outputs"
PART1_RESULTS = ROOT / "outputs" / "results"
PART2_WINDOWS = ROOT / "part2" / "outputs" / "windows"


def get_spark(app_name="graph"):
    spark = (
        SparkSession.builder.master("local[*]").appName(app_name)
        .config("spark.jars.packages", GRAPHFRAMES_PACKAGE)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/graphframes_checkpoints")
    return spark


def spearman(a, b):
    return a.rank().corr(b.rank())


def top_overlap(a, b, k=10):
    return len(set(a.nlargest(k).index) & set(b.nlargest(k).index))


# pagerank where a zone passes its rank on in proportion to the trips on each edge
# (the pagerank of graphframes ignores the weights). ranks add up to the number of zones
def weighted_pagerank(vertices, edges, weight_col="trips", reset=RESET_PROBABILITY,
                      max_iter=PAGERANK_ITERATIONS, return_history=False):
    # graphframes can only be imported after the spark session exists, so not at the top
    from graphframes import GraphFrame
    from graphframes.lib import AggregateMessages as AM

    spark = vertices.sparkSession
    out_weight = edges.groupBy("src").agg(F.sum(weight_col).alias("out_weight"))
    share = (
        edges.join(out_weight, "src")
        .select("src", "dst", (F.col(weight_col) / F.col("out_weight")).alias("share"))
        .cache()
    )
    has_out = {row["src"] for row in out_weight.select("src").collect()}
    rank = {row["id"]: 1.0 for row in vertices.select("id").collect()}
    history = []
    for _ in range(max_iter):
        graph = GraphFrame(spark.createDataFrame(list(rank.items()), ["id", "rank"]), share)
        received = graph.aggregateMessages(
            F.sum(AM.msg).alias("received"), sendToDst=AM.src["rank"] * AM.edge["share"]
        )
        got = {row["id"]: row["received"] for row in received.collect()}
        dangling = sum(r for v, r in rank.items() if v not in has_out) / len(rank)
        new_rank = {v: reset + (1 - reset) * (got.get(v, 0.0) + dangling) for v in rank}
        history.append(max(abs(new_rank[v] - rank[v]) for v in rank))
        rank = new_rank
    share.unpersist()
    result = pd.Series(rank, name="pagerank").rename_axis("id")
    return (result, history) if return_history else result


def build_tables():
    spark = get_spark("build_graph")

    trips = spark.read.parquet(str(PARQUET / "trips_clean"))
    zones = spark.read.parquet(str(PARQUET / "zones"))
    weather = spark.read.parquet(str(PARQUET / "weather_clean"))

    # day types, same definitions as part 1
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

    # one edge per (pick up zone, drop off zone, period). sums, so merged zones can be added up exactly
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

    # one vertex per zone, zone lookup columns as they are (notebook 1 cleans them)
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

    n_trips = trips.count()
    total_edge_trips = edges_all.agg(F.sum("trips")).first()[0]
    print(f"trips in trips_clean       : {n_trips:,}")
    print(f"trips on the edges (all)   : {total_edge_trips:,}  ({'same' if n_trips == total_edge_trips else 'DIFFERENT'})")
    print(f"vertices                   : {vertices.count()}")
    print(f"edges (all / snow / normal): {edges_all.count():,} / {edges_snow.count():,} / {edges_normal.count():,}")
    assert n_trips == total_edge_trips, "some trips got lost when we built the edges"
    print("graph tables written to", GRAPH)


if __name__ == "__main__":
    build_tables()
