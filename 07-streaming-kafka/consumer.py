import json
import os
from collections import Counter
from kafka import KafkaConsumer

TOPIC_NAME = "citibike_trips_stream"
BOOTSTRAP_SERVERS = ["127.0.0.1:19092"]


def main():
    os.makedirs(os.path.join("data-lake", "streaming"), exist_ok=True)
    output_file = os.path.join("data-lake", "streaming", "citibike_events.jsonl")

    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="citibike-analytics-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=15000,
    )

    print(f"Écoute temps réel sur le topic '{TOPIC_NAME}'...")
    bike_counter = Counter()
    user_counter = Counter()
    received = 0

    with open(output_file, mode="a", encoding="utf-8") as out:
        for message in consumer:
            event = message.value
            received += 1
            bike_counter[event["rideable_type"]] += 1
            user_counter[event["user_type"]] += 1

            out.write(json.dumps(event) + "\n")
            out.flush()

            print(
                f"[CONSUMER] #{received} reçu -> {event['start_station_name']} "
                f"| Vélos: {dict(bike_counter)} | Usagers: {dict(user_counter)}"
            )

    consumer.close()
    print(f"Consommation terminée ({received} événements sauvegardés dans {output_file}).")


if __name__ == "__main__":
    main()
