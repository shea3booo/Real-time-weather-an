# Kafka (KRaft mode, no ZooKeeper, no Docker)

Download Kafka from kafka.apache.org, then from the Kafka folder:

```bash
# one time: generate a cluster id and format storage
KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties

# start the broker
bin/kafka-server-start.sh config/kraft/server.properties
```

Then from this repo: `python kafka/create_topics.py`

Test:
```bash
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic weather_raw --from-beginning
```

Topics:
- `weather_raw`: raw rows from the Python producer
- `weather_clean`: cleaned data from NiFi
