"""Creates the Kafka topics weather_raw and weather_clean."""

from kafka.admin import KafkaAdminClient,NewTopic
from kafka.errors import TopicAlreadyExistsError



def create_topics() -> None:
    """Create both topics using KafkaAdminClient.

    Must: do not crash if a topic already exists.
    """

    admin_client = KafkaAdminClient(
        bootstrap_servers="localhost:9092",
        client_id="weather_admin"
    )

    topics = [
        NewTopic(
            name="weather_raw",
            num_partitions=3,
            replication_factor=1
        ),
        NewTopic(
            name="weather_clean",
            num_partitions=3,
            replication_factor=1
        )
    ]

    try:
        for topic in topics:
            try:
                topic_futures = admin_client.create_topics(
                    new_topics=[topic]
                )

                topic_futures[topic.name].get(timeout=10)

                print(f"Topic '{topic.name}' created successfully.")

            except TopicAlreadyExistsError:
                print(f"Topic '{topic.name}' already exists.")

    finally:
        admin_client.close()




def main() -> None:
    create_topics()

if __name__ == "__main__":
    main()
