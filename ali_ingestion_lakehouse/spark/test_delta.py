from pyspark.sql import SparkSession # type: ignore

spark = (
    SparkSession.builder
    .appName("Test-Delta-SILO")
    .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension"
    )
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

data = [
    (1, 10, "normal"),
    (2, 15, "degradation"),
    (3, 20, "normal")
]

df = spark.createDataFrame(
    data,
    ["unit_id", "time_cycles", "status"]
)

path = "s3a://lakehouse/_test_delta"

df.write.format("delta").mode("overwrite").save(path)

print("\nLecture de la table Delta depuis SILO :")
spark.read.format("delta").load(path).show()

spark.stop()
