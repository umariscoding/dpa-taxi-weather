from pathlib import Path

from pyspark.sql import SparkSession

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
