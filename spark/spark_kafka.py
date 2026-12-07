
from pyspark.sql.functions import (
    from_json,
    col,
    to_timestamp
)

from pyspark.sql.types import StructField, StringType

from weather_schema import weather_schema


def read_weather_from_kafka(spark):

    # 1. Read data from Kafka
    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "weather_clean")
        .option("startingOffsets", "latest")
        .load()
    )

    # 2. Convert Kafka value from binary to string
    json_df = kafka_df.selectExpr(
        "CAST(value AS STRING) AS json_data"
    )

    # 3. Add a field to store corrupted JSON records
    schema_with_corrupt_record = weather_schema.add(
        StructField("_corrupt_record", StringType(), True)
    )

    # 4. Parse JSON
    parsed_df = (
        json_df
        .select(
            col("json_data"),
            from_json(
                col("json_data"),
                schema_with_corrupt_record,
                {"columnNameOfCorruptRecord": "_corrupt_record"}
            ).alias("data")
        )
    )

    # 5. Separate valid and invalid records
    valid_df = (
        parsed_df
        .filter(
            col("data").isNotNull()
            & col("data._corrupt_record").isNull()
        )
        .select("data.*")
        .drop("_corrupt_record")
        .withColumn(
            "ingestion_time",
            to_timestamp(col("ingestion_timestamp"))
        )
    )

    invalid_df = (
        parsed_df
        .filter(
            col("data").isNull()
            | col("data._corrupt_record").isNotNull()
        )
        .select("json_data")
    )

    return valid_df, invalid_df