from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, upper

spark = (SparkSession.builder
    .appName("DeltaTransformations")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate())

BRONZE = "/data/delta/bronze/events"
SILVER = "/data/delta/silver/events"

# ── Leer Bronze ───────────────────────────────────────────
bronze_df = spark.read.format("delta").load(BRONZE)

# ── Silver: limpiar + normalizar ──────────────────────────
silver_df = (bronze_df
    .filter(col("amount") > 0)                    # drop negatives
    .dropDuplicates(["event_id"])                # idempotencia
    .withColumn("country", upper(col("country")))
    .withColumn("tier", when(col("amount") > 200, "premium")
                          .when(col("amount") > 50,  "standard")
                          .otherwise("low"))
)

silver_df.write.format("delta").mode("overwrite").save(SILVER)

# ── Time Travel: leer versión anterior ───────────────────
old_df = (spark.read.format("delta")
    .option("versionAsOf", 0)   # primera versión
    .load(BRONZE))

# ── Ver historial del Delta Table ─────────────────────────
dt = DeltaTable.forPath(spark, BRONZE)
dt.history().show(truncate=False)

# ── MERGE: upsert eficiente ───────────────────────────────
(dt.alias("target")
   .merge(silver_df.alias("source"),
          "target.event_id = source.event_id")
   .whenMatchedUpdateAll()
   .whenNotMatchedInsertAll()
   .execute())