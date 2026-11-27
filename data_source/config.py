"""Settings for the producer. All values come from the .env file."""

# TODO: load .env (python-dotenv), then read each value with os.getenv

DATASET_PATH = None             # DATASET_PATH
SEND_INTERVAL = None            # SEND_INTERVAL (seconds between messages)

KAFKA_BOOTSTRAP_SERVERS = None  # KAFKA_BOOTSTRAP_SERVERS
RAW_TOPIC = None                # RAW_TOPIC (weather_raw)
