# NiFi Weather ETL

## Purpose

This NiFi flow reads weather messages from Kafka, cleans and validates them, then sends valid messages to Kafka for Spark.

## Data Flow

```text
weather_raw
    |
ConsumeKafka
    |
JoltTransformJSON
    |
ReplaceText
    |
ValidateJson
    | valid
PublishKafka
    |
weather_clean

Invalid or failed messages
    |
PutFile
    |
D:\BigData\nifi-rejected

-----------------------------------------
Processor Details
1. ConsumeKafka
   - Reads JSON messages from the weather_raw topic.
   - Uses the Kafka connection service configured in NiFi.
2. JoltTransformJSON
   - Renames air-quality fields to consistent snake_case names.
   - Keeps the other weather fields.
3. ReplaceText
   - Changes negative air-quality values to JSON null.
   - Does not change negative temperatures or coordinates.
   - Wind speed and wind direction are separate fields.
4. ValidateJson
   - Checks that each message follows the weather JSON schema.
   - Required fields are country, location_name, event_timestamp, and ingestion_timestamp.
5. PublishKafka
   - Sends valid messages to the weather_clean topic.
6. PutFile
   - Saves messages that fail transformation or validation to D:\BigData\nifi-rejected.
Kafka Settings
- Bootstrap server: localhost:9092
- Input topic: weather_raw
- Output topic: weather_clean
- Kafka security protocol: PLAINTEXT
Test
Start Kafka and NiFi. Start the NiFi processors, then send one JSON message to weather_raw.

A valid message should appear in weather_clean. For a negative-value test, set an air-quality field such as air_quality_PM10 to -ve value. The output should contain air_quality_pm10: null. Negative temperature and latitude values should remain unchanged.

Check NiFi bulletins and the rejection folder if the message does not appear in weather_clean.
Notes
- The CSV file is an input to the Python Producer. NiFi reads Kafka messages; it does not read the CSV directly.
- The Producer sends messages to weather_raw.
- Spark can read the cleaned messages from weather_clean.
- Keep local settings in .env. Do not commit .env, Kafka or NiFi installation folders, or local runtime files.