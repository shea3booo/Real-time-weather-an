# Real-Time Weather Analytics (Dataset Version)
Big Data Course Project

End-to-end pipeline that replays a weather **CSV dataset** as a real-time stream:
it is sent to Kafka row by row, cleaned with NiFi, analysed with Spark Structured Streaming,
and stored in PostgreSQL.

> **Note:** the Python/Spark files are a skeleton (function names + docstrings).
> The team implements the function bodies.

## Architecture

```
Dataset (CSV)
      |
      v
Python Data Producer
      |
      v
Kafka: weather_raw
      |
      v
Apache NiFi (ETL)
      |
      v
Kafka: weather_clean
      |
      v
Apache Spark Structured Streaming
      |
      v
Analytics
      |
      v
PostgreSQL
```

Details: [docs/architecture.md](docs/architecture.md), [docs/data-flow.md](docs/data-flow.md), [docs/dataset.md](docs/dataset.md).

## Technologies

| Stage | Tool | Role |
|---|---|---|
| Source | CSV dataset | Replaces the live API |
| Producer | Python | Reads the CSV row by row and publishes JSON to Kafka |
| Messaging | Apache Kafka (KRaft, no ZooKeeper) | Topics `weather_raw` and `weather_clean` |
| ETL | Apache NiFi | Validate, handle missing values, unify names/types/timestamps |
| Processing | Spark Structured Streaming | Windowed analytics on `weather_clean` |
| Storage | PostgreSQL | Stores the analytics results |

## Repository structure

```
weather-analytics-dataset/
├── README.md
├── requirements.txt
├── .gitignore
├── .env.example
├── docs/            architecture, data flow, dataset description, report
├── data/            put the CSV dataset here
├── data_source/     Python producer (CSV -> Kafka)
├── kafka/           topic creation script
├── nifi/            ETL flow + notes
├── spark/           streaming job, schema, analytics
├── database/        init.sql, queries.sql
├── dashboard/       optional
├── scripts/         helper run scripts
└── tests/
```

## Setup (no Docker)

1. Install: Python 3.10+, Java 11/17, Kafka (KRaft), NiFi, Spark 3.5, PostgreSQL.
2. `python -m venv .venv && source .venv/bin/activate`
3. `pip install -r requirements.txt`
4. `cp .env.example .env` and fill in the Postgres credentials and `DATASET_PATH`.
   **Never commit `.env`.**
5. Put the CSV in `data/` and describe its columns in `docs/dataset.md`.

## How to run

Each component in its own terminal, in this order:

```bash
# 1. Start Kafka (KRaft) - see kafka/README.md
# 2. Create the topics
python kafka/create_topics.py
# 3. Create the database tables
psql -U <user> -d weather_analytics -f database/init.sql
# 4. Start NiFi and import the flow from nifi/flows/ - see nifi/README.md
# 5. Start the Spark job
bash scripts/run_spark.sh
# 6. Start the producer last, so Spark and NiFi are ready to receive
bash scripts/run_producer.sh
```

## Implementation roadmap

1. Repository setup
2. Explore the dataset (columns, types, missing values) and fill `docs/dataset.md`
3. Kafka setup (topics, test producer/consumer)
4. Python producer: CSV -> `weather_raw`
5. NiFi ETL: `weather_raw` -> `weather_clean`
6. Spark Streaming analytics
7. PostgreSQL storage
8. Integration testing
9. Dashboard (optional)

## Design decisions

- A CSV dataset replaces the API: simpler, reproducible, no API limits.
- The producer replays rows with a delay to simulate a real-time stream.
- Separate topics for raw and clean data.
- Kafka KRaft mode, no ZooKeeper.
- PostgreSQL for analytics results.
- Dashboard only after the core pipeline works.

## Team

| Member | Component |
|---|---|
| | Producer |
| | Kafka |
| | NiFi |
| | Spark |
| | Database |
| | Dashboard / Docs / Testing |

> Every member must understand and be able to explain their code in the discussion.
