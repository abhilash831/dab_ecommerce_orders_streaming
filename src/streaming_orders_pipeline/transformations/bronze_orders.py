
"""Bronze layer: Raw order events ingested from orders_inbox."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="bronze_orders",
    comment="Raw order events ingested incrementally from orders_inbox via Auto Loader"
)
def bronze_orders():

    # Read the environment-specific landing path from pipeline configuration.
    input_path = spark.conf.get("orders.input_path")

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option(
            "cloudFiles.schemaHints",
            "event_id STRING, order_id STRING, customer_id INT, amount DOUBLE, status STRING, event_timestamp STRING"
        )
        .option("pathGlobFilter", "*.json")
        .load(input_path)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_source_file"),
            F.current_timestamp().alias("_ingested_at")
        )
    )
