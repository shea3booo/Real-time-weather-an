"""Step 1: read the CSV dataset and publish it row by row to Kafka (weather_raw)."""

import config


def load_dataset(path: str):
    """Read the CSV file.

    Input : path to the CSV
    Output: a pandas DataFrame (or an iterator over rows)
    Must  : fail with a clear message if the file does not exist
    """
    pass


def row_to_message(row) -> dict:
    """Convert one CSV row into the JSON-serializable message dict.

    Must: follow the structure defined in docs/data-flow.md
    Must: handle missing values (NaN -> None)
    Decide: keep the original timestamp or replace it with the current time
    """
    pass


def create_producer():
    """Create and return a KafkaProducer.

    Must: serialize values as JSON (utf-8), use config.KAFKA_BOOTSTRAP_SERVERS
    """
    pass


def send_to_kafka(producer, message: dict) -> None:
    """Publish one message to config.RAW_TOPIC (use the city as the key if available)."""
    pass


def stream_dataset(producer, rows) -> None:
    """Loop over the rows: row_to_message -> send_to_kafka -> sleep(config.SEND_INTERVAL).

    Must: log progress (e.g. every 100 rows)
    Must: one bad row must not stop the stream (catch + log)
    """
    pass


def main() -> None:
    """Entry point: load the dataset, create the producer, stream the rows, flush and close."""
    pass


if __name__ == "__main__":
    main()
