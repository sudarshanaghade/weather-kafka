# consumer.py

import json
from kafka import KafkaConsumer
from pymongo import MongoClient
from config import (
    KAFKA_BROKER, KAFKA_TOPIC,
    MONGO_URI, MONGO_DB, MONGO_COLLECTION
)


def main():
    # ── Kafka Consumer Setup ──────────────────────────────────
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),

        # "earliest" → process all messages from the beginning
        # "latest"   → only new messages after consumer starts
        auto_offset_reset="earliest",

        # Consumer group: Kafka tracks which messages this group has seen
        group_id="weather-consumer-group",

        enable_auto_commit=True,
    )

    # ── MongoDB Setup ─────────────────────────────────────────
    client     = MongoClient(MONGO_URI)
    db         = client[MONGO_DB]
    collection = db[MONGO_COLLECTION]

    print(f"[Consumer] Listening on topic '{KAFKA_TOPIC}'...\n")

    for message in consumer:
        weather_doc = message.value   # already deserialized to dict

        # Insert into MongoDB
        result = collection.insert_one(weather_doc)

        print(f"[Consumer] Saved → {weather_doc['city']} | "
              f"{weather_doc['temperature_c']}°C | "
              f"MongoDB ID: {result.inserted_id}")


if __name__ == "__main__":
    main()