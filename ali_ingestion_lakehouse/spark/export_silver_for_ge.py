
from pyspark.sql import SparkSession # type: ignore

spark = (
    SparkSession.builder
    .appName("Export-Silver-For-Great-Expectations")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

SILVER_PATH = "s3a://lakehouse/silver/engine_telemetry_clean"
EXPORT_PATH = "/opt/spark-apps/silver_validation_export"

print("Lecture de Silver...")

df = spark.read.format("delta").load(SILVER_PATH)

print(f"Nombre de lignes Silver : {df.count()}")

(
    df.write
    .mode("overwrite")
    .option("header", "true")
    .csv(EXPORT_PATH)
)

print(f"Export terminé : {EXPORT_PATH}")

spark.stop()
