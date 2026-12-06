# NiFi Weather ETL

## Purpose

NiFi receives weather messages from Kafka, transforms and validates them, then publishes valid messages to Kafka for Spark.

NiFi reads from Kafka. It does not read the CSV file directly.

## Data Flow

```text
Kafka: weather_raw
        |
   ConsumeKafka
        |
 JoltTransformJSON
        |
   ReplaceText
        |
    ValidateJson
      /       \
   valid     invalid or failure
     |              |
 PublishKafka     PutFile
     |              |
Kafka: weather_clean
```

Processor failures are also sent to `PutFile`.

## Processors

1. **ConsumeKafka**
   - Reads messages from the `weather_raw` topic.

2. **JoltTransformJSON**
   - Renames air-quality fields to consistent `snake_case` names.
   - Keeps the other weather fields.

3. **ReplaceText**
   - Changes negative values in air-quality fields to JSON `null`.
   - Keeps negative temperatures and coordinates unchanged.

4. **ValidateJson**
   - Checks that each message follows the weather JSON schema.
   - Required fields: `country`, `location_name`, `event_timestamp`, and `ingestion_timestamp`.

5. **PublishKafka**
   - Publishes valid messages to the `weather_clean` topic.

6. **PutFile**
   - Saves messages that fail processing so they can be reviewed.

## Kafka Settings

- Kafka server: `localhost:9092`
- Input topic: `weather_raw`
- Output topic: `weather_clean`
- Security protocol: `PLAINTEXT`

The Kafka connection service must be enabled in NiFi.

## Rejected Messages

On the current computer, `PutFile` saves rejected messages to:

```text
D:\BigData\nifi-rejected
```

This is a local folder on the computer running NiFi. It is not shared with the team.

When using this flow on another computer:

1. Open the `PutFile` processor's settings.
2. Change **Directory** to a folder on that computer, for example:

   ```text
   C:\nifi-rejected
   ```

3. Create the folder if it does not exist.
4. Make sure the account running NiFi can write to that folder.

## Test

Before sending the full dataset:

1. Start Kafka and NiFi.
2. Start a Kafka consumer on `weather_clean`.
3. Send one test JSON message to `weather_raw`.
4. Check that the valid message appears in `weather_clean`.
5. For a negative-value test, set an air-quality field such as `air_quality_PM10` to `-12.5`. The output should contain `air_quality_pm10: null`.
6. Confirm that negative temperature or coordinate values remain unchanged.
7. If a message does not appear in `weather_clean`, check the NiFi bulletins and the rejected-message folder.

## Notes

- The Python Producer reads the CSV and sends messages to `weather_raw`.
- NiFi processes Kafka messages and sends valid output to `weather_clean`.
- Spark can read the cleaned messages from `weather_clean`.
- The clean output is in Kafka; NiFi does not automatically create a clean CSV file.
- Keep local settings in `.env`. Do not commit `.env`, the dataset, or Kafka/NiFi installation and runtime files.