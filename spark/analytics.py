from pyspark.sql import functions as F


def weather_windows(df, window, watermark):
    df = df.withWatermark("ingestion_time", watermark)

    result = (
        df.groupBy(
            F.window("ingestion_time", window),
            "country"
        )
        .agg(
            F.round(F.avg("temperature_celsius"), 2).alias("avg_temp_c"),
            F.round(F.max("temperature_celsius"), 2).alias("max_temp_c"),
            F.round(F.min("temperature_celsius"), 2).alias("min_temp_c"),
            F.round(F.avg("humidity"), 2).alias("avg_humidity"),
            F.round(F.avg("pressure_mb"), 2).alias("avg_pressure_mb"),
            F.round(F.sum("precip_mm"), 2).alias("total_precip_mm"),
            F.count("*").alias("record_count")
        )
        .select(
            "country",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_temp_c",
            "max_temp_c",
            "min_temp_c",
            "avg_humidity",
            "avg_pressure_mb",
            "total_precip_mm",
            "record_count"
        )
    )

    return result


def wind_windows(df, window, watermark):
    df = df.withWatermark("ingestion_time", watermark)

    result = (
        df.groupBy(
            F.window("ingestion_time", window),
            "country"
        )
        .agg(
            F.round(F.avg("wind_mph"), 2).alias("avg_wind_mph"),
            F.max("gust_mph").alias("max_gust_mph"),
            F.mode("wind_direction").alias("prevailing_direction"),
            F.count("*").alias("record_count")
        )
        .select(
            "country",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_wind_mph",
            "max_gust_mph",
            "prevailing_direction",
            "record_count"
        )
    )

    return result


def air_quality_windows(df, window, watermark):
    df = df.withWatermark("ingestion_time", watermark)

    result = (
        df.groupBy(
            F.window("ingestion_time", window),
            "country"
        )
        .agg(
            F.round(F.avg("air_quality_pm25"), 2).alias("avg_pm25"),
            F.round(F.avg("air_quality_pm10"), 2).alias("avg_pm10"),
            F.round(F.avg("air_quality_ozone"), 2).alias("avg_ozone"),
            F.round(F.avg("air_quality_nitrogen_dioxide"), 2).alias("avg_no2"),
            F.round(F.avg("air_quality_us_epa_index"), 2).alias("avg_epa_index"),
            F.count("*").alias("record_count")
        )
        .select(
            "country",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "avg_pm25",
            "avg_pm10",
            "avg_ozone",
            "avg_no2",
            "avg_epa_index",
            "record_count"
        )
    )

    return result


def detect_strong_wind(df, gust_threshold):
    return df.filter(
        F.col("gust_mph").isNotNull() &
        (F.col("gust_mph") >= gust_threshold)
    )


def detect_pollution_spikes(df, pm25_threshold):
    return df.filter(
        F.col("air_quality_pm25").isNotNull() &
        (F.col("air_quality_pm25") >= pm25_threshold)
    )