# NiFi ETL

Goal: read `weather_raw`, clean, and publish to `weather_clean`.

## Suggested processors

1. **ConsumeKafka**: topic `weather_raw`, group id `nifi-weather`
2. **ValidateRecord / EvaluateJsonPath**: check required fields
3. **Missing values**: replace nulls with defaults, or route invalid records to `failure`
4. **JoltTransformJSON**: unify field names and data types
5. **UpdateRecord**: normalise the timestamp to `yyyy-MM-dd'T'HH:mm:ss`
6. **PublishKafka**: topic `weather_clean`

## Export

Export the flow as JSON into `nifi/flows/` and document here what each processor does
(needed for the discussion).
