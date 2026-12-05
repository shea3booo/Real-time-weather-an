
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


spark = (
    SparkSession.builder
    .appName("TestWindMode")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

try:
    # Generate test streaming data
    df = (
        spark.readStream
        .format("rate")
        .option("rowsPerSecond", 10)
        .load()
    )

    # Create sample wind directions
    df = df.withColumn(
        "wind_direction",
        F.when(F.col("value") % 4 == 0, "N")
        .when(F.col("value") % 4 == 1, "N")
        .when(F.col("value") % 4 == 2, "E")
        .otherwise("W")
    )

    # Apply watermark and window
    result = (
        df.withWatermark("timestamp", "2 seconds")
        .groupBy(
            F.window("timestamp", "5 seconds")
        )
        .agg(
            F.mode("wind_direction").alias("prevailing_direction")
        )
    )

    # Start streaming query
    query = (
        result.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "checkpoints/test_wind_mode")
        .start()
    )

    query.awaitTermination(30)

finally:
    spark.stop()
