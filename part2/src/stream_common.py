from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
BOOTSTRAP = "kafka:9092"
TOPIC = "taxi-trips"

DATA = "/workspace/data/parquet"        # part 1 tables
OUT = "/workspace/part2/outputs"        # results of the stream
CHECKPOINTS = "/workspace/part2/checkpoints"

# the replayed month, a trip outside of it has a wrong clock
MONTH_START = "2026-02-01"
MONTH_END = "2026-03-01"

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


def add_status(parsed, spark):
    """Check every message. status = the first problem we find, or 'ok'. The rules are the
    same as in part 1."""
    zone_ids = [r[0] for r in spark.read.parquet(f"{DATA}/zones").select("LocationID").collect()]
    duration_min = (F.col("dropoff_time").cast("long") - F.col("event_time").cast("long")) / 60

    mandatory = ["trip_id", "event_time", "dropoff_time", "pu_zone", "do_zone", "distance", "fare"]
    missing = F.lit(False)
    for name in mandatory:
        missing = missing | F.col(name).isNull()

    bad_time = (F.col("event_time") < F.lit(MONTH_START).cast("timestamp")) | (
        F.col("event_time") >= F.lit(MONTH_END).cast("timestamp"))
    # 264 = unknown, 265 = outside NYC. a pick up there is not useful, a drop off in 265 is fine
    bad_zone = (~F.col("pu_zone").isin(zone_ids) | F.col("pu_zone").isin(264, 265)
                | ~F.col("do_zone").isin(zone_ids) | (F.col("do_zone") == 264))
    outlier = ((F.col("fare") <= 0) | (F.col("fare") > 500)
               | (F.col("distance") <= 0) | (F.col("distance") > 100)
               | (duration_min < 1) | (duration_min > 180))

    status = (
        F.when(missing, "malformed")
        .when(bad_time, "wrong timestamp")
        .when(bad_zone, "unknown zone")
        .when(outlier, "outlier")
        .otherwise("ok")
    )
    return parsed.withColumn("status", status)


def clean_stream(spark, watermark, max_offsets=None):
    """kafka -> clean trips without duplicates. The watermark is also the time after which
    the duplicate check forgets a trip_id, so its state does not grow forever."""
    checked = add_status(parse(read_topic(spark, max_offsets)), spark)
    ok = checked.where("status = 'ok'").withWatermark("event_time", watermark)
    return ok.dropDuplicatesWithinWatermark(["trip_id"])


def window_counts(clean, size="15 minutes"):
    """Trips and average fare per pick up zone in tumbling event time windows."""
    return (
        clean.groupBy(F.window("event_time", size).alias("w"), "pu_zone")
        .agg(F.count("*").alias("trips"), F.avg("fare").alias("avg_fare"))
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "pu_zone", "trips", "avg_fare",
        )
    )


def add_baseline(windows, spark):
    """Join the windows with the part 1 tables: the normal trips of that zone, weekday and
    hour (baseline_normal) and the zone names (zones)."""
    baseline = spark.read.parquet(f"{DATA}/baseline_normal").select(
        F.col("PULocationID").alias("pu_zone"), "dow", "hour", "avg_trips_hour")
    zones = spark.read.parquet(f"{DATA}/zones").select(
        F.col("LocationID").alias("pu_zone"), F.col("Borough").alias("borough"), F.col("Zone").alias("zone"))

    joined = (
        windows
        .withColumn("dow", F.dayofweek("window_start"))
        .withColumn("hour", F.hour("window_start"))
        .join(baseline, ["pu_zone", "dow", "hour"], "left")
        .join(zones, "pu_zone", "left")
        .withColumn("normal_trips", F.col("avg_trips_hour") / 4)
        .withColumn("ratio", F.col("trips") / F.col("normal_trips"))
    )
    flag = (
        F.when(F.col("normal_trips") < 5, "too quiet to judge")
        .when(F.col("ratio") >= 1.5, "busier than normal")
        .when(F.col("ratio") <= 0.5, "quieter than normal")
        .otherwise("normal")
    )
    return joined.withColumn("flag", flag).drop("dow", "hour", "avg_trips_hour")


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
