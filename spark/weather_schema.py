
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

    StructField("air_quality_Carbon_Monoxide", DoubleType(), True),
    StructField("air_quality_Ozone", DoubleType(), True),
    StructField("air_quality_Nitrogen_dioxide", DoubleType(), True),
    StructField("air_quality_Sulphur_dioxide", DoubleType(), True),
    StructField("air_quality_PM2.5", DoubleType(), True),
    StructField("air_quality_PM10", DoubleType(), True),

    StructField("air_quality_us-epa-index", IntegerType(), True),
    StructField("air_quality_gb-defra-index", IntegerType(), True)
])

