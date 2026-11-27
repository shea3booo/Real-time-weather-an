# Architecture

```
Dataset (CSV) -> Python Producer -> Kafka (weather_raw) -> NiFi (ETL)
-> Kafka (weather_clean) -> Spark Structured Streaming -> Analytics -> PostgreSQL
```

## Components

**Dataset (CSV)**: the data source, stored in `data/`.

**Python producer**: reads the CSV row by row, converts each row to JSON, publishes it to Kafka with a small delay to simulate a stream.

**Kafka**: transports data between components.
- `weather_raw`: raw rows from the producer
- `weather_clean`: data after the NiFi ETL

**NiFi**: reads `weather_raw`, validates, handles missing values, checks data types, unifies field names and timestamp format, publishes to `weather_clean`.

**Spark**: consumes `weather_clean` with Structured Streaming and computes windowed analytics.

**PostgreSQL**: stores the Spark results.
