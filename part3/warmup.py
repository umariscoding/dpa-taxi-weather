# runs when the docker image is built. it starts spark once so the graphframes jar gets downloaded
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[1]").appName("warmup")
    .config("spark.jars.packages", "graphframes:graphframes:0.8.4-spark3.5-s_2.12")
    .getOrCreate()
)
import graphframes  # the python part comes inside the jar, so this only works after spark started
print("graphframes ok", graphframes.__name__)
spark.stop()
