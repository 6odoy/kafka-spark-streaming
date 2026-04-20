from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, window, sum, count, avg, to_timestamp
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType
)

# ── Schema del evento ────────────────────────────────────
schema = StructType([
    StructField("event_id",   StringType()),
    StructField("user_id",    StringType()),
    StructField("product_id", StringType()),
    StructField("category",   StringType()),
    StructField("amount",     DoubleType()),
    StructField("quantity",   IntegerType()),
    StructField("country",    StringType()),
    StructField("timestamp",  StringType()),
])

# ── SparkSession con Kafka + Delta ────────────────────────
spark = (SparkSession.builder
    .appName("KafkaStreamConsumer")
    .master("spark://spark-master:7077")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "io.delta:delta-spark_2.12:3.1.0")
    .getOrCreate())

spark.sparkContext.setLogLevel("WARN")

# ── Leer stream desde Kafka ───────────────────────────────
raw_stream = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "events")
    .option("startingOffsets", "latest")
    .load())

# ── Parsear JSON + castear timestamp ─────────────────────
events = (raw_stream
    .select(from_json(col("value").cast("string"), schema).alias("data"))
    .select("data.*")
    .withColumn("event_time", to_timestamp(col("timestamp")))
)

# ── Window aggregation: ventas por categoría cada 1 min ──
agg_stream = (events
    .withWatermark("event_time", "2 minutes")   # late data tolerance
    .groupBy(
        window(col("event_time"), "1 minute"),
        col("category")
    )
    .agg(
        sum("amount").alias("total_revenue"),
        count("*").alias("num_events"),
        avg("amount").alias("avg_amount")
    )
)

# ── Sink 1: consola (debug) ───────────────────────────────
console_query = (events.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(processingTime="10 seconds")
    .start())

# ── Sink 2: Delta Lake (Bronze) ───────────────────────────
delta_query = (events.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/data/checkpoints/bronze")
    .start("/data/delta/bronze/events"))

spark.streams.awaitAnyTermination()