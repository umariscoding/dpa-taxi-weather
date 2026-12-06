from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
BOOTSTRAP = "kafka:9092"
TOPIC = "taxi-trips"

DATA = "/workspace/data/parquet"        # part 1 tables
OUT = "/workspace/part2/outputs"        # results of the stream
CHECKPOINTS = "/workspace/part2/checkpoints"

# the message schema. times are text in the message, we turn them into timestamps in parse()
MESSAGE_SCHEMA = StructType([
    StructField("trip_id", StringType()),
    StructField("event_time", StringType()),
    StructField("dropoff_time", StringType()),
    StructField("pu_zone", IntegerType()),
    StructField("do_zone", IntegerType()),
    StructField("distance", DoubleType()),
    StructField("fare", DoubleType()),
    StructField("passengers", IntegerType()),
    StructField("replay_clock", StringType()),
])


def get_spark():
    spark = (
        SparkSession.builder.master("local[2]").appName("part2")
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .config("spark.sql.session.timeZone", "UTC")  # the times in the messages are UTC
        .config("spark.sql.shuffle.partitions", "4")  # small data, the default 200 is too many
        .config("spark.driver.memory", "2g")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_topic(spark, max_offsets=None):
    """The kafka topic as a stream. max_offsets = how many messages per micro batch."""
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
    )
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    return reader.load()


def parse(raw):
    """kafka rows -> one row per message with typed columns. A broken message gives nulls."""
    text = raw.select(F.col("value").cast("string").alias("text"))
    parsed = text.withColumn("p", F.from_json("text", MESSAGE_SCHEMA))
    return parsed.select(
        "text",
        F.col("p.trip_id").alias("trip_id"),
        F.to_timestamp("p.event_time").alias("event_time"),
        F.to_timestamp("p.dropoff_time").alias("dropoff_time"),
        F.col("p.pu_zone").alias("pu_zone"),
        F.col("p.do_zone").alias("do_zone"),
        F.col("p.distance").alias("distance"),
        F.col("p.fare").alias("fare"),
        F.col("p.passengers").alias("passengers"),
        F.to_timestamp("p.replay_clock").alias("replay_clock"),
    ).withColumn("delay_s", F.col("replay_clock").cast("long") - F.col("event_time").cast("long"))


def run(writer, live_seconds=0):
    """Start a query. live_seconds = 0: process everything in the topic and stop.
    live_seconds > 0: keep running that long, so new messages from a running producer are read."""
    if live_seconds:
        query = writer.trigger(processingTime="5 seconds").start()
        query.awaitTermination(live_seconds)
        query.stop()
    else:
        query = writer.trigger(availableNow=True).start()
        query.awaitTermination()
    return query
