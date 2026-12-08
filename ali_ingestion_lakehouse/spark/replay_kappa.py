
from pyspark.sql import SparkSession # type: ignore
from pyspark.sql.functions import ( # type: ignore
    col,
    from_json,
    current_timestamp
)
from pyspark.sql.types import ( # type: ignore
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType
)

# ==================================================
# 1. CONFIGURATION
# ==================================================

spark = (
    SparkSession.builder
    .appName("MaintiPredictive-Kappa-Replay")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

KAFKA_TOPIC = "iot.engines.telemetry"

REPLAY_PATH = "s3a://lakehouse/replay/engine_telemetry"

CHECKPOINT_PATH = "/opt/spark/checkpoints/kappa_replay"


# ==================================================
# 2. SCHEMA JSON MQTT
# ==================================================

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


# ==================================================
# 3. RELECTURE DEPUIS KAFKA
# ==================================================

print("========================================")
print("DEMARRAGE DU REPLAY KAPPA")
print("========================================")

print(f"Topic Kafka : {KAFKA_TOPIC}")
print("Position de lecture : earliest")

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)


# ==================================================
# 4. DECODAGE DES EVENEMENTS
# ==================================================

replay_stream = (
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
    .withColumn("replay_timestamp", current_timestamp())
)


# ==================================================
# 5. ECRITURE DELTA DU REPLAY
# ==================================================

query = (
    replay_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .trigger(availableNow=True)
    .start(REPLAY_PATH)
)

print(f"Destination Delta : {REPLAY_PATH}")
print(f"Checkpoint : {CHECKPOINT_PATH}")
print("Traitement des événements Kafka disponibles...")

query.awaitTermination()

print("========================================")
print("REPLAY KAPPA TERMINE")
print("========================================")

spark.stop()
