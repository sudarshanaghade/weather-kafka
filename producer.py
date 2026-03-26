# producer.py

import time
import json
import requests
from datetime import datetime, timezone
from kafka import KafkaProducer
from config import (
    KAFKA_BROKER, KAFKA_TOPIC,
    LATITUDE, LONGITUDE, CITY_NAME,
    FETCH_INTERVAL_SECONDS
)


def fetch_weather():
    """
    Calls Open-Meteo API and returns a clean weather dict.
    API docs: https://open-meteo.com/en/docs
    """
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "current_weather": True,          # temp, windspeed, weathercode
        "hourly": "relative_humidity_2m", # humidity at 2m height
    }

    response = requests.get(url, params=params, timeout=10)
    response.raise_for_status()
    data = response.json()

    current = data["current_weather"]

    # Humidity: hourly array, grab index 0 (current hour estimate)
    humidity = data["hourly"]["relative_humidity_2m"][0]

    weather_payload = {
        "city":        CITY_NAME,
        "latitude":    LATITUDE,
        "longitude":   LONGITUDE,
        "temperature_c":  current["temperature"],
        "windspeed_kmh":  current["windspeed"],
        "weather_code":   current["weathercode"],
        "humidity_pct":   humidity,
        "fetched_at":  datetime.now(timezone.utc).isoformat(),
    }

    return weather_payload


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        # Ensures message is acknowledged by broker before moving on
        acks="all",
    )

    print(f"[Producer] Started. Sending to topic '{KAFKA_TOPIC}' every {FETCH_INTERVAL_SECONDS}s\n")

    while True:
        try:
            payload = fetch_weather()
            producer.send(KAFKA_TOPIC, value=payload)
            producer.flush()  # make sure it's actually sent

            print(f"[Producer] Sent → {payload['city']} | "
                  f"{payload['temperature_c']}°C | "
                  f"Wind: {payload['windspeed_kmh']} km/h | "
                  f"Humidity: {payload['humidity_pct']}% | "
                  f"At: {payload['fetched_at']}")

        except requests.RequestException as e:
            print(f"[Producer] API Error: {e}")

        except Exception as e:
            print(f"[Producer] Unexpected error: {e}")

        time.sleep(FETCH_INTERVAL_SECONDS)


if __name__ == "__main__":
    main()