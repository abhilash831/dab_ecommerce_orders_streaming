"""
Silver layer dataset for order events with validation and cleaning.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.table(
    name="silver_orders",
    comment="Cleaned and validated order events streamed from bronze_orders",
    cluster_by=["status"],
    table_properties={"delta.enableRowTracking": "true"},
)
@dp.expect_or_drop("valid_event_id", "event_id IS NOT NULL")
@dp.expect_or_drop("valid_order_id", "order_id IS NOT NULL")
@dp.expect_or_drop("valid_customer_id", "customer_id IS NOT NULL")
@dp.expect_or_drop("positive_amount", "amount > 0")
@dp.expect_or_drop("valid_status", "status IN ('PLACED', 'SHIPPED', 'DELIVERED', 'CANCELLED')")
def silver_orders():
    """
    Stream and validate order events from bronze layer.
    """
    return (
        spark.readStream.table("bronze_orders")
        .filter(F.col("_rescued_data").isNull())
        .select(
            F.col("event_id"),
            F.col("order_id"),
            F.col("customer_id"),
            F.col("amount"),
            F.col("status"),
            F.to_timestamp("event_timestamp").alias("event_timestamp"),
            F.col("_source_file"),
            F.col("_ingested_at"),
            F.current_timestamp().alias("_silver_processed_at"),
        )
    )