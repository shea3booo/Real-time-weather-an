"""Analytics functions. Each takes a streaming DataFrame and returns a new one."""

from pyspark.sql import DataFrame


def weather_windows(df: DataFrame, window: str, watermark: str) -> DataFrame:
    """Per city, per time window: averages of the weather columns (temperature, humidity,
    wind speed, pressure...) and the max wind gust.
    Must: use withWatermark + groupBy(window, city)
    """
    pass


def air_quality_windows(df: DataFrame, window: str, watermark: str) -> DataFrame:
    """(only if the dataset has air quality columns)
    Per city, per time window: averages of PM2.5, PM10, NO2, O3...
    """
    pass


def detect_strong_wind(df: DataFrame, gust_threshold: float) -> DataFrame:
    """(optional) Keep only the records where the wind is above the threshold."""
    pass


def detect_pollution_spikes(df: DataFrame, pm25_threshold: float) -> DataFrame:
    """(optional) Keep only the records where PM2.5 is above the threshold."""
    pass
