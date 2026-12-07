from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)

weather_schema = StructType([
    StructField("country", StringType(), True),
    StructField("location_name", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),

    StructField("temperature_celsius", DoubleType(), True),
    StructField("temperature_fahrenheit", DoubleType(), True),
    StructField("condition_text", StringType(), True),

    StructField("wind_mph", DoubleType(), True),
    StructField("wind_degree", IntegerType(), True),
    StructField("wind_direction", StringType(), True),

    StructField("pressure_mb", DoubleType(), True),
    StructField("precip_mm", DoubleType(), True),
    StructField("humidity", IntegerType(), True),
    StructField("cloud", IntegerType(), True),

    StructField("feels_like_celsius", DoubleType(), True),
    StructField("visibility_km", DoubleType(), True),
    StructField("visibility_miles", DoubleType(), True),
    StructField("uv_index", DoubleType(), True),
    StructField("gust_mph", DoubleType(), True),

    StructField("air_quality_carbon_monoxide", DoubleType(), True),
    StructField("air_quality_ozone", DoubleType(), True),
    StructField("air_quality_nitrogen_dioxide", DoubleType(), True),
    StructField("air_quality_sulphur_dioxide", DoubleType(), True),
    StructField("air_quality_pm25", DoubleType(), True),
    StructField("air_quality_pm10", DoubleType(), True),

    StructField("air_quality_us_epa_index", IntegerType(), True),
    StructField("air_quality_gb_defra_index", IntegerType(), True),

    StructField("event_timestamp", StringType(), True),
    StructField("ingestion_timestamp", StringType(), True)
])
