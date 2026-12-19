"""Bronze -> Silver : clean the raw transactions.

Source (bronze) : dataengineering.endtoend.transactions (uploaded raw data)
Target (silver) : transactions_silver
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F


# Canonical product names keyed on product_id. The bronze product_name column
# arrives with random casing (UPPER, lower, sWAPPED), leading/trailing spaces and
# doubled internal spaces, but every product_id maps to exactly one product, so
# the id is the reliable join key for the cleaned name.
CANONICAL_PRODUCTS = [
    ("P001", "Wireless Mouse"),
    ("P002", "USB-C Cable"),
    ("P003", "Mechanical Keyboard"),
    ("P004", "Notebook"),
    ("P005", "Ballpoint Pen Pack"),
    ("P006", "Coffee Mug"),
    ("P007", "Water Bottle"),
    ("P008", "Desk Lamp"),
    ("P009", "Phone Charger"),
    ("P010", "Backpack"),
    ("P011", "T-Shirt"),
    ("P012", "Running Shoes"),
    ("P013", "Yoga Mat"),
    ("P014", "Protein Bar"),
    ("P015", "Headphones"),
]


def _clean_text(col):
    """Trim and collapse any run of whitespace to a single space."""
    return F.regexp_replace(F.trim(col), "\\s+", " ")


@dp.table(
    name="transactions_silver",
    comment="Cleaned transactions: canonical product names, trimmed strings, "
    "recomputed totals, deduplicated on transaction_id.",
)
@dp.expect_all_or_drop({
    "valid_transaction_id": "transaction_id IS NOT NULL",
    "valid_transaction_date": "transaction_date IS NOT NULL",
    "valid_customer_id": "customer_id IS NOT NULL",
    "valid_product_id": "product_id IS NOT NULL",
    "valid_quantity": "quantity > 0",
    "valid_unit_price": "unit_price > 0",
})
def transactions_silver():
    bronze = spark.readStream.table("dataengineering.endtoend.transactions")

    product_map = spark.createDataFrame(
        CANONICAL_PRODUCTS, ["product_id", "canonical_product_name"]
    )

    # Stream-static join: bronze is the stream, the 15-row map is static.
    # All cleaning expressions are applied in a single withColumns() call.
    silver = (
        bronze
        .join(F.broadcast(product_map), "product_id", "left")
        .withColumns({
            # Canonical name when product_id is known; otherwise fall back
            # to a trimmed, whitespace-collapsed, title-cased raw name.
            "product_name": F.coalesce(
                F.col("canonical_product_name"),
                F.initcap(_clean_text(F.col("product_name"))),
            ),
            # Standardize the remaining text columns (trim + collapse whitespace).
            "category": _clean_text(F.col("category")),
            "store_location": _clean_text(F.col("store_location")),
            "payment_method": _clean_text(F.col("payment_method")),
            # Recompute the total from quantity x unit_price so the silver layer
            # always has an internally consistent amount (DECIMAL for money).
            "total_amount": F.expr(
                "CAST(round(quantity * unit_price, 2) AS DECIMAL(10,2))"
            ),
            # Calendar day of the transaction, used by the gold daily aggregate.
            "transaction_day": F.to_date("transaction_date"),
            # When this row was processed by the pipeline.
            "ingested_at": F.current_timestamp(),
        })
        .drop("canonical_product_name")
    )

    # Defensive deduplication on the business key: drop duplicate transaction_ids
    # that arrive within the watermark window.
    return (
        silver.withWatermark("transaction_date", "30 minutes")
        .dropDuplicatesWithinWatermark(["transaction_id"])
    )
