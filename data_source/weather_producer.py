"""Step 1: read the CSV dataset and publish it row by row to Kafka (weather_raw)."""
import math
from datetime import datetime, timezone
import pandas as pd
import config
from pathlib import Path
from kafka import KafkaProducer
import json
import time


def load_dataset(path: str):
    """Read the CSV file in chunks and yield records one by one."""

    file_path = Path(path)
    if not file_path.is_file():
        raise FileNotFoundError(f'{file_path} is not a file')

    def row_iterator():
        for chunk in pd.read_csv(file_path, chunksize=1000):
            for row in chunk.to_dict(orient='records'):
                yield row
    return row_iterator()



def row_to_message(row) -> dict:

    message = row.copy()

    for key,value in message.items():
        if  isinstance(value, float) and math.isnan(value)  :
            message[key] = None

    timestamp = datetime.now(timezone.utc).isoformat()

    message["event_timestamp"] = timestamp
    message["ingestion_timestamp"] = timestamp


    return message



def create_producer():
    producer = KafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
                             value_serializer=lambda v: json.dumps(v).encode('utf-8')
                             )
    return producer



def send_to_kafka(producer, message: dict):
    return producer.send(
        config.RAW_TOPIC,
        key=message['location_name'].encode('utf-8'),
        value=message
    )



def stream_dataset(producer, rows) -> None:
    sent_count = 0
    error_count = 0

    for row in rows:
        try:
            message = row_to_message(row)
            send_to_kafka(producer, message).get(timeout=10)

            sent_count += 1

            if sent_count % 100 == 0:
                print(f"Sent {sent_count} records to Kafka")

        except Exception as e:
            error_count += 1
            print(f"Error processing row: {e}")

        time.sleep(config.SEND_INTERVAL)

    producer.flush()

    print(f"Streaming finished!")
    print(f"Successfully sent: {sent_count}")
    print(f"Failed records: {error_count}")



def main() -> None:
    producer = create_producer()
    try:
        rows = load_dataset(config.DATASET_PATH)
        stream_dataset(producer, rows)

    finally:
        producer.close()



if __name__ == "__main__":
    main()
