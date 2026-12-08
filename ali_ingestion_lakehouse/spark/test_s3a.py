from pyspark.sql import SparkSession # type: ignore

spark = (
    SparkSession.builder
    .appName("Test-S3A-SILO")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

data = [("S3A fonctionne",), ("Connexion SILO réussie",)]
df = spark.createDataFrame(data, ["message"])

path = "s3a://lakehouse/_test_s3a"

df.write.mode("overwrite").text(path)

print("\nLecture des données depuis SILO :")
spark.read.text(path).show(truncate=False)

spark.stop()
