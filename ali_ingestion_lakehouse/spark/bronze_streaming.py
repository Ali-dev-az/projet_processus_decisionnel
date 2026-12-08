
from pyspark.sql import SparkSession # type: ignore
from pyspark.sql.functions import col, from_json, current_timestamp # type: ignore
from pyspark.sql.types import ( # type: ignore
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType
)

# 1. Création de la session Spark
spark = (
    SparkSession.builder
    .appName("MaintiPredictive-Bronze")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# 2. Schéma des événements MQTT
fields = [
    StructField("unit_id", IntegerType(), True),
    StructField("time_cycles", IntegerType(), True),
]

fields += [
    StructField(f"op_setting_{i}", DoubleType(), True)
    for i in range(1, 4)
]

fields += [
    StructField(f"s_{i}", DoubleType(), True)
    for i in range(1, 22)
]

fields += [
    StructField("event_timestamp", StringType(), True),
    StructField("source_name", StringType(), True),
]

schema = StructType(fields)

# 3. Lecture du flux Kafka
kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "iot.engines.telemetry")
    .option("startingOffsets", "earliest")
    .load()
)

# 4. Décodage JSON et conservation des métadonnées Kafka
bronze_stream = (
    kafka_stream
    .select(
        col("value").cast("string").alias("raw_value"),
        col("key").cast("string").alias("kafka_key"),
        col("offset").alias("kafka_offset"),
        col("partition").alias("kafka_partition"),
        col("timestamp").alias("kafka_timestamp")
    )
    .withColumn("data", from_json(col("raw_value"), schema))
    .select(
        "data.*",
        "raw_value",
        "kafka_key",
        "kafka_offset",
        "kafka_partition",
        "kafka_timestamp"
    )
    .withColumn("ingestion_timestamp", current_timestamp())
)

# 5. Écriture continue dans Delta Lake Bronze
DELTA_PATH = "s3a://lakehouse/bronze/engine_telemetry"
CHECKPOINT_PATH = "/opt/spark/checkpoints/bronze"

query = (
    bronze_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start(DELTA_PATH)
)

print("Streaming Bronze démarré.")
print(f"Destination : {DELTA_PATH}")
print(f"Checkpoint : {CHECKPOINT_PATH}")

query.awaitTermination()
