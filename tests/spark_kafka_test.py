
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("WeatherKafkaTest")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7"
    )
    .getOrCreate()
)

print("Spark Version:", spark.version)

try:
    df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "weather_clean")
        .load()
    )

    print("Kafka Connector loaded successfully!")

except Exception as e:
    print("Error:", e)

finally:
    spark.stop()
