"""Read weather_clean from Kafka -> analytics -> write to PostgreSQL."""


def create_spark_session():
    """Build and return the SparkSession."""
    pass


def read_from_kafka(spark):
    """Return a streaming DataFrame subscribed to the weather_clean topic."""
    pass


def parse_messages(raw_df):
    """Cast the Kafka 'value' to string, parse the JSON with message_schema,
    flatten nested fields, and convert the timestamp to event_time.
    Must: drop rows with null event_time
    """
    pass


def write_to_postgres(table_name: str):
    """Return a function (batch_df, batch_id) for foreachBatch
    that appends the batch to the given table through JDBC."""
    pass


def start_queries(parsed_df):
    """Apply the analytics functions and start one writeStream per result table.
    Each query needs its own checkpointLocation."""
    pass


def main() -> None:
    """Entry point: session -> read -> parse -> start_queries -> awaitAnyTermination."""
    pass


if __name__ == "__main__":
    main()
