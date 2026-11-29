"""Settings for the producer. All values come from the .env file."""

import os
from dotenv import load_dotenv

load_dotenv()

DATASET_PATH = os.getenv(
    "DATASET_PATH",
    r"D:\weather-analytics-dataset\data\raw_data\GlobalWeatherRepository-selected-columns.csv"
)

SEND_INTERVAL = float(os.getenv("SEND_INTERVAL", "1"))

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

RAW_TOPIC = os.getenv("RAW_TOPIC", "weather_raw")


