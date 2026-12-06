
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("TestWindModeBatch")
    .master("local[*]")
    .getOrCreate()
)

data = [
    ("N",),
    ("N",),
    ("E",),
    ("W",),
    ("N",),
    ("E",)
]

df = spark.createDataFrame(data, ["wind_direction"])

result = df.agg(
    F.mode("wind_direction").alias("prevailing_direction")
)

result.show()

spark.stop()
