
import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import paho.mqtt.client as mqtt # type: ignore

# Configuration MQTT
BROKER = "localhost"
PORT = 1883
TOPIC = "sensors/engines/telemetry"

# Colonnes du dataset NASA C-MAPSS
COLUMNS = (
    ["unit_id", "time_cycles", "op_setting_1",
     "op_setting_2", "op_setting_3"]
    + [f"s_{i}" for i in range(1, 22)]
)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--file",
        default="data/raw/test_FD001.txt"
    )
    parser.add_argument("--limit", type=int, default=20)
    parser.add_argument("--delay", type=float, default=0.5)
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent
    data_path = project_root / args.file

    if not data_path.exists():
        raise FileNotFoundError(f"Dataset introuvable : {data_path}")

    df = pd.read_csv(
        data_path,
        sep=r"\s+",
        header=None,
        names=COLUMNS
    )

    df = df.head(args.limit)

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2
    )

    print(f"Connexion au broker MQTT {BROKER}:{PORT}...")
    client.connect(BROKER, PORT, 60)
    client.loop_start()

    try:
        for _, row in df.iterrows():
            event = row.to_dict()

            event["unit_id"] = int(event["unit_id"])
            event["time_cycles"] = int(event["time_cycles"])
            event["event_timestamp"] = datetime.now(
                timezone.utc
            ).isoformat()
            event["source_name"] = "mqtt_simulator_fd001"

            payload = json.dumps(event)

            info = client.publish(
                TOPIC,
                payload=payload,
                qos=1
            )
            info.wait_for_publish()

            print(
                f"Message envoyé | moteur={event['unit_id']} "
                f"| cycle={event['time_cycles']}"
            )

            time.sleep(args.delay)

    finally:
        client.loop_stop()
        client.disconnect()

    print(f"\nSimulation terminée : {len(df)} messages envoyés.")


if __name__ == "__main__":
    main()
