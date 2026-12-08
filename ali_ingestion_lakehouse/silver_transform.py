
from pyspark.sql import SparkSession # type: ignore
from pyspark.sql.functions import ( # type: ignore
    col,
    count,
    isnan,
    lit,
    when,
    concat_ws
)
from functools import reduce

# ============================================================
# 1. CONFIGURATION SPARK ET DELTA LAKE
# ============================================================

spark = (
    SparkSession.builder
    .appName("MaintiPredictive-Silver")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

BRONZE_PATH = "s3a://lakehouse/bronze/engine_telemetry"
SILVER_PATH = "s3a://lakehouse/silver/engine_telemetry_clean"
QUARANTINE_PATH = "s3a://lakehouse/quarantine/engine_telemetry"

# ============================================================
# 2. LECTURE DE BRONZE
# ============================================================

print("\n=== Lecture de Bronze ===")

bronze_df = (
    spark.read
    .format("delta")
    .load(BRONZE_PATH)
)

print(f"Nombre de lignes Bronze : {bronze_df.count()}")

# ============================================================
# 3. SUPPRESSION DES DOUBLONS
# ============================================================

print("\n=== Suppression des doublons ===")

deduplicated_df = bronze_df.dropDuplicates(
    ["unit_id", "time_cycles"]
)

print(
    f"Lignes après dédoublonnage : "
    f"{deduplicated_df.count()}"
)

# ============================================================
# 4. IDENTIFICATION DES CAPTEURS FD001 CONSTANTS
# ============================================================

# Ces capteurs sont constants dans le jeu FD001.
CONSTANT_SENSORS = [
    "s_1", "s_5", "s_10",
    "s_16", "s_18", "s_19"
]

# ============================================================
# 5. REGLES DE QUALITE
# ============================================================

required_columns = [
    "unit_id",
    "time_cycles",
    "event_timestamp",
    "source_name"
]

sensor_columns = [
    f"s_{i}" for i in range(1, 22)
]

numeric_columns = [
    "op_setting_1",
    "op_setting_2",
    "op_setting_3"
] + sensor_columns

# Détection des champs obligatoires absents
missing_condition = reduce(
    lambda a, b: a | b,
    [col(c).isNull() for c in required_columns]
)

# Identifiant moteur et cycle strictement positifs
invalid_id_condition = (
    (col("unit_id") <= 0) |
    (col("time_cycles") <= 0)
)

# Détection des valeurs numériques nulles ou non finies
invalid_numeric_conditions = []

for column_name in numeric_columns:
    invalid_numeric_conditions.append(
        col(column_name).isNull() |
        isnan(col(column_name)) |
        (col(column_name) == float("inf")) |
        (col(column_name) == float("-inf"))
    )

invalid_numeric_condition = reduce(
    lambda a, b: a | b,
    invalid_numeric_conditions
)

# Combinaison des règles
invalid_condition = (
    missing_condition |
    invalid_id_condition |
    invalid_numeric_condition
)

# ============================================================
# 6. SEPARATION SILVER / QUARANTINE
# ============================================================

print("\n=== Application des règles de qualité ===")

classified_df = deduplicated_df.withColumn(
    "rejection_reason",
    when(
        missing_condition,
        lit("Champ obligatoire manquant")
    ).when(
        invalid_id_condition,
        lit("Identifiant moteur ou cycle invalide")
    ).when(
        invalid_numeric_condition,
        lit("Valeur numérique absente ou non finie")
    )
)

valid_df = classified_df.filter(
    ~invalid_condition
)

invalid_df = classified_df.filter(
    invalid_condition
)

# ============================================================
# 7. CONSTRUCTION DE SILVER
# ============================================================

silver_df = valid_df.drop("rejection_reason")

# Retrait des capteurs constants de FD001
silver_df = silver_df.drop(*CONSTANT_SENSORS)

print(f"Lignes valides Silver : {silver_df.count()}")
print(f"Lignes invalides : {invalid_df.count()}")

# ============================================================
# 8. ECRITURE DE SILVER
# ============================================================

print("\n=== Écriture de Silver ===")

(
    silver_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(SILVER_PATH)
)

print(f"Silver enregistrée : {SILVER_PATH}")

# ============================================================
# 9. ECRITURE DE QUARANTINE
# ============================================================

print("\n=== Écriture de Quarantine ===")

quarantine_df = invalid_df.withColumn(
    "check_timestamp",
    __import__(
        "pyspark.sql.functions",
        fromlist=["current_timestamp"]
    ).current_timestamp()
)

(
    quarantine_df.write
    .format("delta")
    .mode("append")
    .save(QUARANTINE_PATH)
)

print(f"Quarantine enregistrée : {QUARANTINE_PATH}")

# ============================================================
# 10. BILAN FINAL
# ============================================================

print("\n========== BILAN SILVER ==========")

print(f"Bronze initiale : {bronze_df.count()}")
print(f"Après dédoublonnage : {deduplicated_df.count()}")
print(f"Silver : {silver_df.count()}")
print(f"Quarantine : {invalid_df.count()}")

print("\n=== Aperçu Silver ===")
silver_df.select(
    "unit_id",
    "time_cycles",
    "s_2",
    "s_3",
    "s_4"
).show(10, truncate=False)

print("\nTransformation Bronze -> Silver terminée.")

spark.stop()
