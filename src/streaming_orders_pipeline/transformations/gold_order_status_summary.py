"""Gold layer dataset aggregating order metrics by status."""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

@dp.materialized_view(
    name="gold_order_status_summary",
    comment="Order counts and revenue metrics aggregated by order status",
    cluster_by=["status"],
)
def gold_order_status_summary():
    """Aggregate order counts and revenue metrics by order status."""
    return (
        spark.read.table("silver_orders")
        .groupBy("status")
        .agg(
            F.count("*").alias("order_count"),
            F.sum(F.col("amount").cast("decimal(18, 2)")).alias("total_amount"),
            F.round(F.avg(F.col("amount").cast("decimal(18, 2)")), 2).alias("avg_amount"),
            F.max("event_timestamp").alias("latest_event_timestamp"),
        )
    )
