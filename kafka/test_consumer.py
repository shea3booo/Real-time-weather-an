"""
Test Kafka Consumer.
Reads messages from weather_raw for debugging and verification.
"""

import json
from kafka import KafkaConsumer


BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "weather_raw"
GROUP_ID = "weather_debug_consumer"


def create_consumer():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        value_deserializer=lambda v: json.loads(v.decode("utf-8"))
    )

    return consumer

def consume_messages(consumer):
    print(f"Listening to topic: {TOPIC}")

    try:
        for message in consumer:
            print("Received message:")
            print(json.dumps(message.value, indent=4))

    except KeyboardInterrupt:
        print("Consumer stopped.")

    finally:
        consumer.close()


def main():
    consumer = create_consumer()
    consume_messages(consumer)


if __name__ == "__main__":
    main()