"""shared code for part 3 (graph): the spark session with graphframes and the paths.
build_graph.py and the notebooks use it."""

from pathlib import Path

from pyspark.sql import SparkSession

# same package as in the course graph TP (spark 3.5). the docker image downloads it when it is built
GRAPHFRAMES_PACKAGE = "graphframes:graphframes:0.8.4-spark3.5-s_2.12"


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
