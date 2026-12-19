"""Silver -> Gold : track daily transactions.

Source (silver) : transactions_silver
Target (gold)   : daily_transactions_gold (one row per transaction day)
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="daily_transactions_gold",
    comment="Daily transaction tracking: one row per transaction day with "
    "counts, revenue, items sold and unique customers.",
)
def daily_transactions_gold():
    return (
        spark.read.table("transactions_silver")
        .groupBy("transaction_day")
        .agg(
            F.count("*").alias("transaction_count"),
            F.countDistinct("customer_id").alias("unique_customers"),
            F.sum("quantity").alias("items_sold"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_transaction_value"),
        )
        .orderBy("transaction_day")
    )
