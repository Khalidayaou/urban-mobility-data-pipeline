import csv
import glob
import json
import os
import time
from kafka import KafkaProducer

TOPIC_NAME = "citibike_trips_stream"
BOOTSTRAP_SERVERS = ["127.0.0.1:19092"]


def main():
    csv_files = glob.glob(os.path.join("data-lake", "raw", "citibike", "*.csv"))
    if not csv_files:
        print("Aucun fichier CSV trouvé dans data-lake/raw/citibike/")
        return

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    source_file = csv_files[0]
    print(f"Diffusion en streaming vers le topic '{TOPIC_NAME}' depuis : {source_file}")

    sent_count = 0
    with open(source_file, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            event = {
                "ride_id": row["ride_id"],
                "rideable_type": row["rideable_type"],
                "started_at": row["started_at"],
                "ended_at": row["ended_at"],
                "start_station_name": row["start_station_name"],
                "end_station_name": row["end_station_name"],
                "user_type": row["member_casual"],
            }
            producer.send(TOPIC_NAME, value=event)
            sent_count += 1
            print(f"[PRODUCER] Événement #{sent_count} envoyé : {event['ride_id']} | {event['rideable_type']} | {event['start_station_name']}")
            time.sleep(0.3)

            if sent_count >= 50:
                break

    producer.flush()
    producer.close()
    print("Diffusion streaming terminée (50 événements envoyés).")


if __name__ == "__main__":
    main()
