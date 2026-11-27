# Data Flow

1. The producer reads one row from the CSV and builds a JSON message.
2. The message is published to `weather_raw`.
3. NiFi consumes `weather_raw`, cleans it, publishes to `weather_clean`.
4. Spark reads `weather_clean`, parses the JSON with the schema in `spark/schema.py`.
5. Spark computes windowed analytics and writes the results to PostgreSQL.

## Message structure

TODO: define the JSON structure once the dataset columns are known (see `docs/dataset.md`).

## Analytics ideas (depends on the available columns)

- Average temperature / humidity / wind speed per city per time window
- Max wind gust, strong wind detection
- Average pollutants (PM2.5, PM10, NO2, O3) and pollution spikes, if the dataset has them
- Comparison between cities
