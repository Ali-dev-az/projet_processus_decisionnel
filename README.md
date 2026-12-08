# Maintenance Prédictive de Moteurs Aéronautiques (IoT)

## Partie Data Engineering — Ali Azzouzi

**Projet académique :** Maintenance prédictive de moteurs aéronautiques  
**Architecture :** IoT · MQTT · Apache Kafka · Apache Spark · Delta Lake · Kappa Architecture
**Statut :** Pipeline Data Engineering opérationnel et testé

---

## 1. Présentation

Cette partie du projet consiste à mettre en place une architecture d'ingestion, de stockage et de traitement de données IoT pour un système de maintenance prédictive de moteurs aéronautiques.

Les données proviennent du dataset **NASA C-MAPSS**, notamment de la sous-partie FD001.

L'objectif est de simuler la transmission des données de télémétrie des moteurs, de les acheminer vers Apache Kafka, puis de les traiter avec Apache Spark dans une architecture Lakehouse reposant sur Delta Lake et un stockage objet compatible S3.

Le pipeline comprend également :
- Une couche Bronze pour conserver les données brutes.
- Une couche Silver pour nettoyer et transformer les données.
- Une zone Quarantine pour isoler les données invalides.
- Des contrôles de qualité avec Great Expectations.
- Un mécanisme de rejeu des événements Kafka selon le principe de l'architecture Kappa.

## 2. Architecture réalisée

L'architecture Data Engineering mise en place est la suivante :

```text
NASA C-MAPSS (FD001)
        |
        v
Simulateur Python
        |
        v
MQTT Publisher (Paho)
        |
        v
Mosquitto MQTT Broker
        |
        v
MQTT Source Connector
(Kafka Connect / Stream Reactor)
        |
        v
Apache Kafka
iot.engines.telemetry
        |
        v
Spark Structured Streaming
        |
        v
SILO - Stockage objet S3 compatible
        |
        v
Delta Lake
        |
        +----------------------+
        |                      |
        v                      v
     BRONZE                 REPLAY
  Données brutes        Rejeu Kafka
        |
        v
  Transformation
     Spark
        |
        +----------------------+
        |                      |
        v                      v
      SILVER               QUARANTINE
 Données nettoyées      Données invalides
        |
        v
 Great Expectations
 Contrôle qualité
```

### Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python 3.13 | Simulation et scripts de traitement |
| Pandas | Lecture et préparation des données |
| Paho MQTT | Publication des événements MQTT |
| Mosquitto 2 | Broker MQTT |
| Apache Kafka 4.1.2 | Messagerie distribuée |
| Kafka Connect | Intégration MQTT vers Kafka |
| Stream Reactor 11.0.0 | Connecteur MQTT Source |
| Apache Spark 4.1.2 | Traitement distribué et streaming |
| Delta Lake 4.1.0 | Stockage transactionnel des données |
| SILO | Stockage objet compatible S3 |
| Hadoop AWS 3.4.2 | Accès au stockage S3 depuis Spark |
| Great Expectations 1.25.0 | Validation de la qualité des données |
| Docker Compose | Déploiement des services |

## 3. Dataset NASA C-MAPSS

Le projet utilise le dataset NASA C-MAPSS, notamment la sous-partie FD001.

Le fichier utilisé pour la simulation est :

```text
data/raw/train_FD001.txt
```

Chaque ligne contient :
- `unit_id` : identifiant du moteur.
- `time_cycles` : cycle de fonctionnement.
- `op_setting_1`, `op_setting_2`, `op_setting_3` : paramètres opérationnels.
- `s_1` à `s_21` : mesures des capteurs.

Chaque événement JSON contient également :
- `event_timestamp` : date et heure de génération.
- `source_name` : origine des données.

Le simulateur utilise actuellement la source `mqtt_simulator_fd001`.

## 4. Ingestion des données avec MQTT

### Simulateur Python

Fichier :

```text
ali_ingestion_lakehouse/simulator_mqtt.py
```

Le simulateur :
1. Lit les données du dataset FD001.
2. Transforme chaque ligne en événement JSON.
3. Se connecte au broker Mosquitto.
4. Publie les événements sur le topic MQTT.

**Topic MQTT :**

```text
sensors/engines/telemetry
```

### Exécution

```bash
source .venv/bin/activate

python ali_ingestion_lakehouse/simulator_mqtt.py --limit 5 --delay 1
```

- `--limit 5` : nombre d'événements à publier.
- `--delay 1` : délai entre deux publications, en secondes.

### Broker Mosquitto

Mosquitto est déployé avec Docker.

Configuration :

```text
mosquitto/config/mosquitto.conf
```

Configuration utilisée :

```conf
listener 1883
allow_anonymous true
persistence true
persistence_location /mosquitto/data/
```

Le broker écoute sur le port `1883`.

Cette configuration est destinée à un environnement local de démonstration, et non à un déploiement en production.

## 5. Apache Kafka et Kafka Connect

Kafka est déployé en mode KRaft, sans ZooKeeper.

**Version :** 4.1.2

| Accès | Adresse |
|---|---|
| Depuis la machine hôte | `localhost:29092` |
| Depuis les conteneurs Docker | `kafka:9092` |

### Topic Kafka

```text
iot.engines.telemetry
```

### Connecteur MQTT Source

Kafka Connect expose son API REST sur le port `8083`.

Le connecteur utilisé est Stream Reactor MQTT Source Connector, version `11.0.0`.

Configuration :

```text
ali_ingestion_lakehouse/kafka_connect_mqtt.json
```

Classe utilisée :

```text
io.lenses.streamreactor.connect.mqtt.source.MqttSourceConnector
```

Le connecteur :
- Se connecte à `tcp://mosquitto:1883`.
- S'abonne à `sensors/engines/telemetry`.
- Transfère les messages vers `iot.engines.telemetry`.

### Vérification

```bash
curl -s http://localhost:8083/connectors/mqtt-engine-source/status | python3 -m json.tool
```

Lors des tests, le connecteur et sa tâche étaient à l'état `RUNNING`.

## 6. Stockage objet et Delta Lake

Le stockage objet SILO est déployé avec Docker et expose son API S3 sur le port `9000`.

La console web est accessible localement sur :

```text
http://localhost:9001
```

Le bucket utilisé est :

```text
lakehouse
```

Spark accède au stockage depuis le réseau Docker avec :

```text
http://minio:9000
```

Les données sont enregistrées au format Delta Lake.

Les chemins de stockage sont :

| Zone | Chemin |
|---|---|
| Bronze | `s3a://lakehouse/bronze/engine_telemetry` |
| Silver | `s3a://lakehouse/silver/engine_telemetry_clean` |
| Quarantine | `s3a://lakehouse/quarantine/engine_telemetry` |
| Replay | `s3a://lakehouse/replay/engine_telemetry` |

Delta Lake permet notamment de gérer les données avec un journal transactionnel et de conserver l'historique des opérations sur les tables.

## 7. Traitement avec Apache Spark — Couche Bronze

Le script principal de streaming est :

```text
ali_ingestion_lakehouse/spark/bronze_streaming.py
```

Il utilise Spark Structured Streaming pour :
1. Lire les événements depuis Kafka.
2. Consommer le topic `iot.engines.telemetry`.
3. Décoder les messages JSON.
4. Conserver les métadonnées Kafka.
5. Ajouter un timestamp d'ingestion.
6. Écrire les données dans la table Delta Bronze.

Les métadonnées conservées comprennent :
- `kafka_key`
- `kafka_offset`
- `kafka_partition`
- `kafka_timestamp`
- `raw_value`
- `ingestion_timestamp`

Le checkpoint du streaming est stocké dans :

```text
/opt/spark/checkpoints/bronze
```

### Résultat du test

La table Bronze contenait **15 événements** lors de la vérification.

Les données ont été écrites dans SILO au format Delta Lake, puis relues avec succès par Spark.

Script de vérification :

```text
ali_ingestion_lakehouse/spark/verify_bronze.py
```

## 8. Transformation — Couche Silver et Quarantine

Le traitement Silver est réalisé avec PySpark.

Script :

```text
ali_ingestion_lakehouse/silver_transform.py
```

Les principales opérations sont :

1. Lecture de la table Bronze.
2. Suppression des doublons selon `unit_id` et `time_cycles`.
3. Vérification de la présence des colonnes obligatoires.
4. Contrôle des identifiants et des cycles.
5. Vérification des valeurs numériques nulles, NaN et infinies.
6. Suppression des capteurs constants identifiés dans FD001.
7. Séparation des données valides et invalides.

Les données valides sont écrites dans la couche Silver.

Les données invalides sont isolées dans la zone Quarantine.

### Résultats obtenus

| Indicateur | Résultat |
|---|---:|
| Événements Bronze | 15 |
| Lignes après déduplication | 10 |
| Lignes Silver | 10 |
| Lignes Quarantine | 0 |

Les six capteurs constants supprimés sont :

```text
s_1, s_5, s_10, s_16, s_18, s_19
```

Les autres mesures de capteurs sont conservées.

## 9. Contrôle qualité avec Great Expectations

Le contrôle qualité est réalisé avec Great Expectations 1.25.0.

Scripts :

```text
ali_ingestion_lakehouse/run_ge_validation.py
ali_ingestion_lakehouse/spark/export_silver_for_ge.py
```

Le processus consiste à :
1. Lire la table Delta Silver avec Spark.
2. Exporter les données vers un CSV de validation.
3. Charger le CSV avec Pandas.
4. Définir les attentes de qualité.
5. Exécuter la validation.
6. Générer un rapport JSON.

Les contrôles portent notamment sur :
- L'existence des colonnes obligatoires.
- L'absence de valeurs nulles dans les colonnes contrôlées.
- La positivité des identifiants moteur et des cycles.
- La validité numérique des mesures.

### Résultat obtenu

| Indicateur | Résultat |
|---|---:|
| Nombre de lignes contrôlées | 10 |
| Nombre d'attentes | 64 |
| Attentes réussies | 64 |
| Attentes échouées | 0 |
| Statut | SUCCESS |

Le rapport est enregistré dans :

```text
ali_ingestion_lakehouse/great_expectations_report.json
```

**Remarque :** cette validation concerne l'échantillon Silver exporté de 10 lignes. Elle ne constitue pas encore une validation exhaustive de l'ensemble du dataset NASA.

## 10. Architecture Kappa — Rejeu des événements

Un mécanisme de rejeu a été développé pour relire les événements Kafka depuis le début du topic et les enregistrer dans une nouvelle table Delta.

Script :

```text
ali_ingestion_lakehouse/spark/replay_kappa.py
```

Le script :
1. Relit le topic Kafka `iot.engines.telemetry`.
2. Utilise `startingOffsets=earliest`.
3. Récupère les événements disponibles.
4. Conserve les métadonnées Kafka.
5. Ajoute un timestamp de rejeu.
6. Écrit les événements dans une table Delta dédiée.

Le traitement utilise `availableNow=True` afin de traiter les événements disponibles puis de s'arrêter.

Checkpoint :

```text
/opt/spark/checkpoints/kappa_replay
```

Destination :

```text
s3a://lakehouse/replay/engine_telemetry
```

### Vérification du rejeu

Script :

```text
ali_ingestion_lakehouse/spark/verify_replay.py
```

Résultat obtenu :

| Indicateur | Résultat |
|---|---:|
| Lignes Bronze | 15 |
| Lignes Replay | 15 |
| Événements rejoués | 15 |

Les offsets et les partitions Kafka ont été conservés.

Le rejeu depuis le début du topic a donc été validé sur les 15 événements de test.

## 11. Arborescence de la partie Ali

```text
ali_ingestion_lakehouse/
│
├── simulator_mqtt.py
├── kafka_connect_mqtt.json
├── silver_transform.py
├── run_ge_validation.py
├── great_expectations_report.json
│
└── spark/
    ├── bronze_streaming.py
    ├── verify_bronze.py
    ├── silver_transform.py
    ├── export_silver_for_ge.py
    ├── test_delta.py
    ├── test_s3a.py
    ├── replay_kappa.py
    ├── verify_replay.py
    │
    └── silver_validation_export/
        └── (export temporaire de validation)
```

Les données brutes, les exports temporaires, les checkpoints et les plugins téléchargés ne sont pas destinés à être versionnés dans Git.

## 12. Bilan des tests

| Étape | Résultat |
|---|---|
| Simulation des données NASA | Validée |
| Publication MQTT | Validée |
| Réception Kafka Connect | Validée |
| Ingestion Kafka | Validée |
| Lecture Kafka avec Spark | Validée |
| Écriture Delta Bronze | Validée |
| Transformation Silver | Validée |
| Isolation Quarantine | Validée |
| Validation Great Expectations | 64/64 réussies |
| Rejeu Kappa | 15 événements rejoués |

Les résultats correspondent aux tests effectués sur un échantillon de 15 événements générés à partir du dataset FD001.

## 13. Ports utilisés

| Service | Port |
|---|---:|
| Mosquitto MQTT | 1883 |
| Kafka depuis la machine hôte | 29092 |
| Kafka depuis Docker | 9092 |
| Kafka Connect REST API | 8083 |
| SILO API S3 | 9000 |
| Console SILO | 9001 |
| Spark Master UI | 8080 |
| Spark Worker UI | 8081 |
| Spark Master | 7077 |

## 14. Limites et améliorations possibles

Les prochaines améliorations pourront porter sur :
- Le traitement de volumes plus importants issus du dataset NASA.
- La validation Great Expectations sur l'ensemble des données Silver.
- L'ajout de règles métier spécifiques aux capteurs.
- La gestion des erreurs et des reprises du streaming.
- La sécurisation des connexions MQTT, Kafka et du stockage objet.
- La supervision des services et des traitements.
- L'intégration avec les parties Machine Learning et BI du projet.

---

**Auteur de la partie Data Engineering :** Ali Azzouzi  
**Projet :** Maintenance Prédictive de Moteurs Aéronautiques (IoT)  
**Statut :** Pipeline MQTT → Kafka → Spark → Delta Lake opérationnel et testé.
