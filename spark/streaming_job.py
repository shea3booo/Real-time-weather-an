
import os

from pyspark.sql import SparkSession

from spark_kafka import read_weather_from_kafka

from analytics import (
    weather_windows,
    air_quality_windows,
    prevailing_wind_direction,
    detect_strong_wind,
    detect_pollution_spikes
)


def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("RealTimeWeatherAnalytics")
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def start_queries(
    weather_df,
    invalid_df,
    gust_threshold,
    pm25_threshold
):

    queries = []

    # 1. Weather Analytics
    weather_result = weather_windows(
        weather_df,
        window="10 minutes",
        watermark="10 minutes"
    )

    weather_query = (
        weather_result.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/weather")
        .start()
    )

    queries.append(weather_query)

    # 2. Air Quality Analytics
    air_quality_result = air_quality_windows(
        weather_df,
        window="10 minutes",
        watermark="10 minutes"
    )

    air_quality_query = (
        air_quality_result.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/air_quality")
        .start()
    )

    queries.append(air_quality_query)

    # 3. Prevailing Wind Direction
    wind_result = prevailing_wind_direction(
        weather_df,
        window="10 minutes",
        watermark="10 minutes"
    )

    wind_query = (
        wind_result.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/wind_direction")
        .start()
    )

    queries.append(wind_query)

    # 4. Strong Wind Detection
    strong_wind_result = detect_strong_wind(
        weather_df,
        gust_threshold=gust_threshold
    )

    strong_wind_query = (
        strong_wind_result
        .select(
            "country",
            "location_name",
            "wind_mph",
            "gust_mph",
            "wind_direction",
            "ingestion_time"
        )
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/strong_wind")
        .start()
    )

    queries.append(strong_wind_query)

    # 5. Pollution Spike Detection
    pollution_result = detect_pollution_spikes(
        weather_df,
        pm25_threshold=pm25_threshold
    )

    pollution_query = (
        pollution_result
        .select(
            "country",
            "location_name",
            "air_quality_PM2.5",
            "ingestion_time"
        )
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/pollution")
        .start()
    )

    queries.append(pollution_query)

    # 6. Invalid Records Monitoring
    invalid_query = (
        invalid_df.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/invalid_records")
        .start()
    )

    queries.append(invalid_query)

    return queries


def main():

    # Read thresholds from environment variables
    gust_threshold = os.getenv("WEATHER_GUST_THRESHOLD")
    pm25_threshold = os.getenv("WEATHER_PM25_THRESHOLD")

    if gust_threshold is None or pm25_threshold is None:
        raise ValueError(
            "Please set WEATHER_GUST_THRESHOLD "
            "and WEATHER_PM25_THRESHOLD before running."
        )

    gust_threshold = float(gust_threshold)
    pm25_threshold = float(pm25_threshold)

    spark = create_spark_session()

    try:

        # Read valid and invalid records from Kafka
        weather_df, invalid_df = read_weather_from_kafka(spark)

        # Start all streaming queries
        queries = start_queries(
            weather_df,
            invalid_df,
            gust_threshold,
            pm25_threshold
        )

        # Keep Spark Streaming running
        spark.streams.awaitAnyTermination()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
