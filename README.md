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
# Real-Time Weather & Air Quality Analytics

A Big Data project for collecting, processing, and analyzing weather and air quality data using **Kafka, Apache NiFi, Apache Spark, and PostgreSQL**.

---

## 1. Team Roles & Responsibilities

| Member | Role | Responsibility |
|:---|:---|:---|
| Ahmed Shaaban | Team Leader & Integration | Supervise, review, and integrate all components. |
| Abdullah | Kafka | Manage Kafka topics and message streaming. |
| Sajed | NiFi & ETL | Clean, validate, and transform data. |
| Osama | Spark & Analytics | Process streaming data and perform analytics. |
| Abdelhamid | Database | Design PostgreSQL tables and store results. |
| Arwa | Data Preparation & Quality | Prepare datasets and validate data quality. |
| Lydia | Python Producer & Testing | Build the producer and test data ingestion. |

**All Members:** Collaborate on integration, testing, and documentation throughout the project.

---

## 2. System Architecture

The project follows an end-to-end Big Data pipeline:

```text
                 Dataset (CSV)
                       |
                       v
              Python Data Producer
                  (Arwa & Lydia)
                       |
                       v
               Kafka: weather_raw
                   (Abdullah)
                       |
                       v
                 Apache NiFi
                    (Sajed)
                  ETL Process
                       |
                       v
              Kafka: weather_clean
                   (Abdullah)
                       |
                       v
       Apache Spark Structured Streaming
                    (Osama)
                 Data Analytics
                       |
                       v
                  PostgreSQL
                 (Abdelhamid)
                       |
                       v
              Dashboard (Optional)


        Ahmed: Overall Supervision,
             Review & Integration
```

### Data Flow

1. **Dataset:** Provides the initial weather and air quality data.
2. **Python Producer:** Reads the dataset and publishes records to Kafka.
3. **Kafka (weather_raw):** Receives and stores raw messages.
4. **Apache NiFi:** Performs data cleaning, validation, and transformation.
5. **Kafka (weather_clean):** Receives the processed messages.
6. **Apache Spark:** Processes streaming data and performs analytics.
7. **PostgreSQL:** Stores the analytical results.
8. **Dashboard (Optional):** Visualizes the processed results.

---

## 3. Project Workflow & Timeline

| Phase | Task | Responsible |
|:---:|---|---|
| 1 | Dataset Selection & Preparation | Arwa & Lydia |
| 2 | Kafka Setup & Topic Creation | Abdullah |
| 3 | Python Producer & Data Ingestion | Lydia & Arwa |
| 4 | Data Cleaning & Transformation (NiFi) | Sajed |
| 5 | Real-Time Processing & Analytics (Spark) | Osama |
| 6 | Database Design & Storage | Abdelhamid |
| 7 | Full Pipeline Integration & Testing | Ahmed + All Members |
| 8 | Documentation & Optional Dashboard | All Members |

---

## 4. Execution Order

The components will be started in the following order:

1. Start PostgreSQL.
2. Start Kafka.
3. Start Apache NiFi.
4. Start Spark Structured Streaming.
5. Start the Python Producer.

Each phase will be tested before moving to the next phase.

---

## 5. Team Collaboration

- Each member is responsible for their assigned component.
- All members participate in integration and testing.
- Code reviews are performed throughout development.
- Team members share knowledge and understand the complete architecture.
- All changes are managed through GitHub branches and Pull Requests.

---

## Project Goal

Build a complete Big Data pipeline that collects, cleans, processes, analyzes, and stores weather and air quality data using **Apache Kafka, Apache NiFi, Apache Spark, and PostgreSQL**.