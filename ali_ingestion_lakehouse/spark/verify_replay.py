
from pyspark.sql import SparkSession # type: ignore

spark = (
    SparkSession.builder
    .appName("Verify-Kappa-Replay")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BRONZE_PATH = "s3a://lakehouse/bronze/engine_telemetry"
REPLAY_PATH = "s3a://lakehouse/replay/engine_telemetry"

bronze_df = spark.read.format("delta").load(BRONZE_PATH)
replay_df = spark.read.format("delta").load(REPLAY_PATH)

bronze_count = bronze_df.count()
replay_count = replay_df.count()

print("\n========== VERIFICATION KAPPA ==========")
print(f"Nombre de lignes Bronze : {bronze_count}")
print(f"Nombre de lignes Replay : {replay_count}")

print("\nAperçu des événements rejoués :")
replay_df.select(
    "unit_id",
    "time_cycles",
    "kafka_offset",
    "kafka_partition",
    "replay_timestamp"
).show(10, truncate=False)

print("\n========== COMPARAISON ==========")

if replay_count > 0:
    print("SUCCESS : des événements ont été rejoués depuis Kafka.")
else:
    print("ATTENTION : aucune ligne dans la table Replay.")

spark.stop()
