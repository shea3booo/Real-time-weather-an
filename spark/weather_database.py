
def write_to_postgres(jdbc_url, db_properties, table_name):
    """
    Return a function compatible with Spark foreachBatch.
    """

    def save_batch(batch_df, batch_id):

        if batch_df.isEmpty():
            return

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

    return save_batch
