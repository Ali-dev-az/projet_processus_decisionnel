
from pyspark.sql import SparkSession # type: ignore

spark = (
    SparkSession.builder
    .appName("Verify-Bronze")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

path = "s3a://lakehouse/bronze/engine_telemetry"

df = spark.read.format("delta").load(path)

print("\n=== Nombre total d'événements Bronze ===")
print(df.count())

print("\n=== Schéma de la table Bronze ===")
df.printSchema()

print("\n=== Échantillon des événements ===")
df.select(
    "unit_id",
    "time_cycles",
    "source_name",
    "kafka_offset",
    "ingestion_timestamp"
).show(10, truncate=False)

spark.stop()
