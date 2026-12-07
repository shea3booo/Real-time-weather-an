
def write_to_postgres(jdbc_url, db_properties, table_name):
    """
    Return a function compatible with Spark foreachBatch.
    """

    def save_batch(batch_df, batch_id):

        if batch_df.isEmpty():
            print(f"Batch {batch_id} is empty. Skipping.")
            return

        print(
            f"Writing batch {batch_id} "
            f"to PostgreSQL table: {table_name}"
        )

        (
            batch_df.write
            .format("jdbc")
            .option("url", jdbc_url)
            .option("dbtable", table_name)
            .option("user", db_properties["user"])
            .option("password", db_properties["password"])
            .option("driver", "org.postgresql.Driver")
            .mode("append")
            .save()
        )

        print(
            f"Batch {batch_id} successfully written "
            f"to {table_name}"
        )

    return save_batch