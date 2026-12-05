
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def weather_windows(
    df: DataFrame,
    window: str,
    watermark: str
) -> DataFrame:
    """
    Calculate weather statistics per location and time window.
    """

    df = df.withWatermark("ingestion_time", watermark)

    result = (
        df
        .groupBy(
            F.window("ingestion_time", window),
            "country",
            "location_name"
        )
        .agg(
            F.round(
                F.avg("temperature_celsius"), 2
            ).alias("avg_temperature"),

            F.round(
                F.avg("humidity"), 2
            ).alias("avg_humidity"),

            F.round(
                F.avg("wind_mph"), 2
            ).alias("avg_wind_speed"),

            F.round(
                F.avg("pressure_mb"), 2
            ).alias("avg_pressure"),

            F.max("gust_mph").alias("max_wind_gust"),

            F.count("*").alias("readings_count")
        )
    )

    return result


def air_quality_windows(
    df: DataFrame,
    window: str,
    watermark: str
) -> DataFrame:
    """
    Calculate air quality averages per location and time window.
    """

    df = df.withWatermark("ingestion_time", watermark)

    result = (
        df
        .groupBy(
            F.window("ingestion_time", window),
            "country",
            "location_name"
        )
        .agg(
            F.round(
                F.avg(F.col("`air_quality_PM2.5`")), 2
            ).alias("avg_pm25"),

            F.round(
                F.avg("air_quality_PM10"), 2
            ).alias("avg_pm10"),

            F.round(
                F.avg("air_quality_Nitrogen_dioxide"), 2
            ).alias("avg_no2"),

            F.round(
                F.avg("air_quality_Ozone"), 2
            ).alias("avg_o3")
        )
    )

    return result


def detect_strong_wind(
    df: DataFrame,
    gust_threshold: float
) -> DataFrame:
    """
    Detect records where wind gust speed reaches the given threshold.
    """

    return df.filter(
        F.col("gust_mph").isNotNull()
        & (F.col("gust_mph") >= gust_threshold)
    )


def detect_pollution_spikes(
    df: DataFrame,
    pm25_threshold: float
) -> DataFrame:
    """
    Detect records where PM2.5 reaches the given threshold.
    """

    return df.filter(
        F.col("`air_quality_PM2.5`").isNotNull()
        & (
            F.col("`air_quality_PM2.5`")
            >= pm25_threshold
        )
    )


def prevailing_wind_direction(
    df: DataFrame,
    window: str,
    watermark: str
) -> DataFrame:
    """
    Find the most frequent wind direction
    per location and time window.
    """

    df = df.withWatermark("ingestion_time", watermark)

    result = (
        df
        .filter(F.col("wind_direction").isNotNull())
        .groupBy(
            F.window("ingestion_time", window),
            "country",
            "location_name"
        )
        .agg(
            F.mode("wind_direction").alias(
                "prevailing_wind_direction"
            ),
            F.count("*").alias("readings_count")
        )
    )

    return result
