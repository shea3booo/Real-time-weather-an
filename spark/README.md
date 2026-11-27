# Spark Structured Streaming

- `schema.py`: StructType of the message
- `analytics.py`: windowed aggregations
- `streaming_job.py`: Kafka -> parse -> analytics -> PostgreSQL

## Run

From the repo root (needs the Kafka connector and the PostgreSQL JDBC driver):

```bash
bash scripts/run_spark.sh
```

## Notes

- With `append` output mode and a watermark, a window is written to the database only after it closes and the watermark passes. The first rows appear with a delay of `WINDOW_DURATION + WATERMARK_DELAY`. Lower both in `.env` while testing.
- If the dataset timestamps are historical, the watermark follows the max event time seen in the stream, so windows still close normally.
