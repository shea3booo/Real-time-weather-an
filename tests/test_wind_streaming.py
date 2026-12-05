
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, mode

spark = (
    SparkSession.builder
    .appName("TestWindMode")
    .master("local[*]")
    .getOrCreate()
)

data = [
    ("Egypt", "Cairo", "N"),
    ("Egypt", "Cairo", "N"),
    ("Egypt", "Cairo", "E"),
    ("Egypt", "Cairo", "N"),
    ("Egypt", "Cairo", "W"),
]

columns = ["country", "location_name", "wind_direction"]

df = spark.createDataFrame(data, columns)

result = (
    df.groupBy("country", "location_name")
    .agg(mode("wind_direction").alias("prevailing_wind_direction"))
)

result.show()

spark.stop()
