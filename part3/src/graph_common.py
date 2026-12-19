from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# same package as in the course graph TP (spark 3.5). the docker image downloads it when it is built
GRAPHFRAMES_PACKAGE = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"

# the choices of our graph model (the notebooks explain them and test them)
MIN_TRIPS_PER_EDGE = 100      # weak edge threshold: an edge needs at least 100 trips in the 30 months
RESET_PROBABILITY = 0.15      # pagerank: 15% of the time the rider jumps to a random zone
PAGERANK_ITERATIONS = 20      # pagerank: the notebook shows the ranks stop changing around here
EXTERNAL_ZONE_ID = 265        # "Outside of NYC" in the zone lookup
UNKNOWN_ZONE_ID = 264         # "Unknown" in the zone lookup


def find_root():
    """finds the project folder (the one with src/ and part3/), starting from this file or the working folder"""
    start = Path(__file__).resolve() if "__file__" in globals() else Path.cwd().resolve()
    for folder in [start, *start.parents]:
        if (folder / "part3").is_dir() and (folder / "src").is_dir():
            return folder
    raise RuntimeError("cannot find the project folder (the one that contains src/ and part3/)")


ROOT = find_root()
PARQUET = ROOT / "data" / "parquet"          # part 1 tables
GRAPH = PARQUET / "graph"                    # our graph tables (build_graph.py and notebook 1 make them)
OUTPUTS = ROOT / "part3" / "outputs"         # csv files and charts (not in git)
PART1_RESULTS = ROOT / "outputs" / "results"
PART2_WINDOWS = ROOT / "part2" / "outputs" / "windows"


def get_spark(app_name="graph"):
    """local spark with the graphframes package (the docker image already has it, so no internet needed)"""
    spark = (
        SparkSession.builder.master("local[*]").appName(app_name)
        .config("spark.jars.packages", GRAPHFRAMES_PACKAGE)
        .config("spark.sql.shuffle.partitions", "8")   # our tables are small, 200 partitions would be too many
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.setCheckpointDir("/tmp/graphframes_checkpoints")   # connected components needs a checkpoint folder
    return spark


def spearman(a, b):
    """rank correlation of two pandas series (1 = same order, 0 = unrelated, -1 = opposite order)"""
    return a.rank().corr(b.rank())


def top_overlap(a, b, k=10):
    """how many of the k highest values of a are also in the k highest of b"""
    return len(set(a.nlargest(k).index) & set(b.nlargest(k).index))


def weighted_pagerank(vertices, edges, weight_col="trips", reset=RESET_PROBABILITY,
                      max_iter=PAGERANK_ITERATIONS, return_history=False):
    """pagerank where an edge with more trips passes on more of the rank.

    the pagerank of graphframes ignores edge weights (a zone gives every out edge the same share).
    for taxi trips that is wrong, so we run the same iteration ourselves with aggregateMessages:

        rank(v) = reset + (1 - reset) * sum over the edges (u -> v) of  rank(u) * trips(u, v) / all out trips of u

    every zone starts with rank 1, and the ranks add up to the number of vertices, like in graphframes.
    with all weights = 1 we get the same as g.pageRank (the notebook checks this).
    a zone without out edges (a dead end) would swallow its rank, so like graphframes we share that
    rank equally between all zones.
    it returns a pandas series (index = vertex id). if asked, also the biggest change per iteration.
    """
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
