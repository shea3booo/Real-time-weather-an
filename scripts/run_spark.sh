#!/usr/bin/env bash
# Adjust package versions to match your Spark/Scala version.
cd "$(dirname "$0")/../spark" && spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3 \
  streaming_job.py
