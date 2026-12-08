
import json
from pathlib import Path

import pandas as pd
import great_expectations as gx


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

EXPORT_DIR = (
    PROJECT_ROOT
    / "ali_ingestion_lakehouse"
    / "spark"
    / "silver_validation_export"
)

REPORT_PATH = (
    PROJECT_ROOT
    / "ali_ingestion_lakehouse"
    / "great_expectations_report.json"
)

# Colonnes numériques de Silver
NUMERIC_COLUMNS = [
    "op_setting_1", "op_setting_2", "op_setting_3",
    "s_2", "s_3", "s_4", "s_6", "s_7",
    "s_8", "s_9", "s_11", "s_12", "s_13",
    "s_14", "s_15", "s_17", "s_20", "s_21"
]

REQUIRED_COLUMNS = [
    "unit_id",
    "time_cycles",
    "event_timestamp",
    "source_name",
    *NUMERIC_COLUMNS
]


# ==================================================
# 2. LECTURE DES DONNEES SILVER
# ==================================================

print("\n========== GREAT EXPECTATIONS ==========")
print("Lecture des données Silver...")

csv_files = sorted(EXPORT_DIR.glob("part-*.csv"))

if not csv_files:
    raise FileNotFoundError(
        f"Aucun fichier CSV trouvé dans {EXPORT_DIR}"
    )

# Un seul fichier pour notre export actuel
df = pd.read_csv(csv_files[0], escapechar="\\")

print(f"Nombre de lignes : {len(df)}")
print(f"Nombre de colonnes : {len(df.columns)}")


# ==================================================
# 3. VERIFICATION PREALABLE DU SCHEMA
# ==================================================

missing_columns = [
    column for column in REQUIRED_COLUMNS
    if column not in df.columns
]

if missing_columns:
    raise ValueError(
        f"Colonnes obligatoires absentes : {missing_columns}"
    )

print("\nSchéma Silver : OK")


# ==================================================
# 4. CREATION DU CONTEXTE GREAT EXPECTATIONS
# ==================================================

context = gx.get_context(mode="ephemeral")

datasource = context.data_sources.add_pandas(
    name="silver_datasource"
)

asset = datasource.add_dataframe_asset(
    name="silver_asset"
)

batch_definition = asset.add_batch_definition_whole_dataframe(
    name="silver_batch"
)


# ==================================================
# 5. CREATION DE LA SUITE DE VALIDATION
# ==================================================

expectations = []

# Vérifier la présence de chaque colonne
for column in REQUIRED_COLUMNS:
    expectations.append(
        gx.expectations.ExpectColumnToExist(
            column=column
        )
    )

# Vérifier les valeurs obligatoires
for column in REQUIRED_COLUMNS:
    expectations.append(
        gx.expectations.ExpectColumnValuesToNotBeNull(
            column=column
        )
    )

# Les identifiants doivent être positifs
for column in ["unit_id", "time_cycles"]:
    expectations.append(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column=column,
            min_value=1
        )
    )

# Les colonnes numériques doivent contenir
# des valeurs finies (pas de +inf ou -inf)
for column in NUMERIC_COLUMNS:
    expectations.append(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column=column,
            min_value=-1e308,
            max_value=1e308
        )
    )

suite = gx.ExpectationSuite(
    name="silver_quality_suite",
    expectations=expectations
)

context.suites.add(suite)


# ==================================================
# 6. EXECUTION DE LA VALIDATION
# ==================================================

validation = gx.ValidationDefinition(
    name="silver_validation",
    data=batch_definition,
    suite=suite
)

print("\nExécution des contrôles qualité...")

result = validation.run(
    batch_parameters={"dataframe": df},
    result_format="SUMMARY"
)


# ==================================================
# 7. AFFICHAGE DES RESULTATS
# ==================================================

print("\n========== RESULTATS ==========")

print("Statut global :", "SUCCESS" if result.success else "FAILED")
print("Nombre de contrôles :", result.statistics["evaluated_expectations"])
print("Contrôles réussis :", result.statistics["successful_expectations"])
print("Contrôles échoués :", result.statistics["unsuccessful_expectations"])

for item in result.results:
    config = item.expectation_config
    expectation_name = config.type
    column = config.kwargs.get("column", "-")
    status = "OK" if item.success else "ECHEC"

    print(f"[{status}] {expectation_name} | {column}")


# ==================================================
# 8. EXPORT DU RAPPORT JSON
# ==================================================

report = {
    "project": "MaintiPredictive",
    "dataset": "Silver Engine Telemetry",
    "rows": len(df),
    "columns": len(df.columns),
    "great_expectations_version": gx.__version__,
    "success": result.success,
    "statistics": result.statistics,
    "results": result.to_json_dict()
}

REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)

with open(REPORT_PATH, "w", encoding="utf-8") as file:
    json.dump(report, file, indent=4, ensure_ascii=False, default=str)

print("\nRapport enregistré :", REPORT_PATH)

print("\n====================================")
print("VALIDATION TERMINEE")
print("====================================")

if not result.success:
    raise SystemExit(1)
