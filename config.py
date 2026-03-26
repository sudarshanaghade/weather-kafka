# config.py

KAFKA_BROKER = "localhost:9092"
KAFKA_TOPIC  = "weather-data"

MONGO_URI    = "mongodb://localhost:27017"
MONGO_DB     = "weather_db"
MONGO_COLLECTION = "weather_readings"

# Open-Meteo API — no API key needed
# Coordinates for Pune, India
LATITUDE  = 18.5204
LONGITUDE = 73.8567
CITY_NAME = "Pune"

FETCH_INTERVAL_SECONDS = 30