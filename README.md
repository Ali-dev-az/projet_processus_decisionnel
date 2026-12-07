# Maintenance Prédictive de Moteurs Aéronautiques (IoT)

## Partie Data Engineering — Ali Azzouzi

**Projet académique :** Maintenance prédictive de moteurs aéronautiques  
**Architecture :** IoT · MQTT · Apache Kafka · Lakehouse · Kappa  
**Statut :** En cours de développement

---

## 1. Présentation

Cette partie du projet consiste à mettre en place une architecture d'ingestion et de traitement de données IoT pour un système de maintenance prédictive de moteurs aéronautiques.

Les données proviennent du jeu de données **NASA C-MAPSS**, qui contient des mesures de fonctionnement et des relevés de capteurs de moteurs simulés.

L'objectif est de simuler une transmission continue des données de télémétrie, de les acheminer vers Apache Kafka, puis de les préparer pour leur stockage et leur traitement dans une architecture Lakehouse.

## 2. Architecture réalisée

La première partie de l'architecture d'ingestion est opérationnelle :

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
        |
        v
iot.engines.telemetry
```

### Technologies utilisées

| Technologie | Rôle |
|---|---|
| Python 3.13 | Simulation des données |
| Pandas | Lecture du dataset NASA |
| Paho MQTT | Publication des messages MQTT |
| Mosquitto 2 | Broker MQTT |
| Apache Kafka 4.1.2 | Messagerie distribuée |
| Kafka Connect | Intégration MQTT vers Kafka |
| Stream Reactor 11.0.0 | Connecteur MQTT Source |
| Docker Compose | Déploiement des services |

## 3. Dataset NASA C-MAPSS

Le projet utilise le dataset **NASA C-MAPSS**, notamment la sous-partie FD001 pour les premiers tests.

Les fichiers contiennent 26 colonnes :

- `unit_id` : identifiant du moteur.
- `time_cycles` : cycle de fonctionnement.
- `op_setting_1`, `op_setting_2`, `op_setting_3` : paramètres opérationnels.
- `s_1` à `s_21` : mesures des 21 capteurs.

Le fichier utilisé pour la simulation est :

```text
data/raw/train_FD001.txt
```

Chaque ligne du dataset est transformée en événement JSON contenant les données du moteur, ainsi que deux informations supplémentaires :

- `event_timestamp` : date et heure de génération de l'événement.
- `source_name` : origine des données.

Le simulateur utilise actuellement le nom de source `mqtt_simulator_fd001`.

## 4. Simulateur MQTT

Le script suivant a été développé :

```text
ali_ingestion_lakehouse/simulator_mqtt.py
```

Il permet de :

1. Lire les données du dataset FD001.
2. Transformer chaque ligne en message JSON.
3. Se connecter au broker Mosquitto.
4. Publier les événements sur le topic MQTT.

**Topic MQTT :**

```text
sensors/engines/telemetry
```

### Exécution

Activer l'environnement virtuel :

```bash
source .venv/bin/activate
```

Lancer une simulation de 5 événements :

```bash
python ali_ingestion_lakehouse/simulator_mqtt.py --limit 5 --delay 1
```

Paramètres :

- `--limit 5` : nombre maximum de messages à publier.
- `--delay 1` : délai entre deux publications, en secondes.

## 5. Broker MQTT — Mosquitto

Mosquitto est déployé dans un conteneur Docker.

Configuration :

```text
mosquitto/config/mosquitto.conf
```

Contenu :

```conf
listener 1883
allow_anonymous true
persistence true
persistence_location /mosquitto/data/
```

Le broker écoute sur le port `1883`.

Cette configuration est destinée à un environnement de démonstration local, et non à un déploiement en production.

## 6. Apache Kafka

Kafka est déployé avec Docker en mode KRaft, sans ZooKeeper.

**Version utilisée :** 4.1.2

Deux adresses sont configurées :

| Accès | Adresse |
|---|---|
| Depuis la machine hôte | `localhost:29092` |
| Depuis les conteneurs Docker | `kafka:9092` |

### Topic Kafka

Le topic suivant a été créé et testé :

```text
iot.engines.telemetry
```

Il reçoit les événements provenant du connecteur MQTT Source.

## 7. Kafka Connect et connecteur MQTT

Kafka Connect est déployé dans un conteneur Docker et expose son API REST sur le port `8083`.

Le connecteur utilisé est **Stream Reactor MQTT Source Connector**, version `11.0.0`.

### Installation

L'archive officielle utilisée :

```text
kafka-connect-mqtt-11.0.0.zip
```

Le fichier JAR principal :

```text
kafka-connect-mqtt-assembly-11.0.0.jar
```

Il est placé dans :

```text
kafka-connect/plugins/mqtt/
```

Le Dockerfile copie le plugin dans l'image :

```dockerfile
FROM apache/kafka:4.1.2

USER root

RUN mkdir -p /opt/kafka/plugins/mqtt

COPY plugins/mqtt/ /opt/kafka/plugins/mqtt/

USER appuser

CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/kafka/config/connect-distributed.properties"]
```

Le fichier `connect-distributed.properties` configure notamment :

```properties
bootstrap.servers=kafka:9092

group.id=connect-cluster

config.storage.topic=connect-configs
offset.storage.topic=connect-offsets
status.storage.topic=connect-status

config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1

key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter

plugin.path=/opt/kafka/plugins

rest.port=8083
rest.advertised.host.name=kafka-connect
```

### Configuration du connecteur

Fichier :

```text
ali_ingestion_lakehouse/kafka_connect_mqtt.json
```

Le connecteur utilise la classe :

```text
io.lenses.streamreactor.connect.mqtt.source.MqttSourceConnector
```

Il écoute le broker :

```text
tcp://mosquitto:1883
```

Il s'abonne au topic :

```text
sensors/engines/telemetry
```

Et transfère les messages vers :

```text
iot.engines.telemetry
```

Le connecteur est enregistré dans Kafka Connect via l'API REST :

```bash
curl -i -X POST \
  -H "Content-Type: application/json" \
  --data @ali_ingestion_lakehouse/kafka_connect_mqtt.json \
  http://localhost:8083/connectors
```

### Vérifier son état

```bash
curl -s http://localhost:8083/connectors/mqtt-engine-source/status | python3 -m json.tool
```

État obtenu lors du dernier test :

- Connector : `RUNNING`
- Task 0 : `RUNNING`
- Version : `11.0.0`

## 8. Test de bout en bout

Un test réel a été effectué pour vérifier le transfert des données entre MQTT et Kafka.

### Terminal 1 — Consommateur Kafka

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic iot.engines.telemetry \
  --from-beginning \
  --max-messages 5
```

### Terminal 2 — Simulateur Python

```bash
source .venv/bin/activate

python ali_ingestion_lakehouse/simulator_mqtt.py --limit 5 --delay 1
```

### Résultat obtenu

| Vérification | Résultat |
|---|---|
| Connexion au broker MQTT | Réussie |
| Publication des événements | 5 messages |
| État du connecteur MQTT | RUNNING |
| État de la tâche Kafka Connect | RUNNING |
| Réception dans Kafka | 5 messages |
| Données JSON reçues | Confirmées |

Les messages reçus contiennent les identifiants des moteurs, les cycles, les paramètres opérationnels et les mesures des capteurs.

**Le transfert Python → MQTT → Kafka Connect → Kafka est donc validé.**

## 9. Ports utilisés

| Service | Port |
|---|---:|
| Mosquitto MQTT | 1883 |
| Kafka (accès machine hôte) | 29092 |
| Kafka Connect REST API | 8083 |
| Kafka (réseau Docker) | 9092 |

## 10. Prochaines étapes

Les travaux suivants restent à réaliser dans la partie Data Engineering :

- [ ] Préparer le stockage objet avec MinIO.
- [ ] Configurer Spark Structured Streaming.
- [ ] Consommer les événements Kafka en continu.
- [ ] Créer la couche Bronze du Lakehouse avec Delta Lake.
- [ ] Ajouter les timestamps d'ingestion et les métadonnées Kafka.
- [ ] Mettre en place les transformations et contrôles de qualité.
- [ ] Créer la couche Silver.
- [ ] Mettre en place Great Expectations.
- [ ] Isoler les données invalides dans une zone Quarantine.
- [ ] Préparer le mécanisme de rejeu Kafka pour démontrer l'architecture Kappa.

---

## 11. Arborescence concernée

```text
projet-predictive-maintenance/
│
├── docker-compose.yml
│
├── mosquitto/
│   ├── config/
│   │   └── mosquitto.conf
│   ├── data/
│   └── log/
│
├── kafka-connect/
│   ├── Dockerfile
│   ├── connect-distributed.properties
│   └── plugins/
│       └── mqtt/
│           └── kafka-connect-mqtt-assembly-11.0.0.jar
│
├── ali_ingestion_lakehouse/
│   ├── simulator_mqtt.py
│   └── kafka_connect_mqtt.json
│
├── data/
│   └── raw/
│       └── train_FD001.txt
│
├── .venv/
│
└── README.md
```

*L'arborescence présente les fichiers concernés par les étapes déjà réalisées. Les autres répertoires du projet global sont en cours de développement.*

---

**Auteur de la partie Data Engineering :** Ali Azzouzi  
**Projet :** Maintenance Prédictive de Moteurs Aéronautiques (IoT)  
**Statut :** Ingestion MQTT vers Kafka opérationnelle — Lakehouse en cours de développement.