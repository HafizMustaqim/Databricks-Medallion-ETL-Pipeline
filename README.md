# End-to-End Medallion ETL Pipeline on Databricks

Built in Databricks Free Edition using Lakeflow / Spark Declarative Pipelines and Delta Lake.

## Architecture
`transactions` (Delta Source) -> `transactions_silver` (Streaming Table, 6 expectations) -> `daily_transactions_gold` (Materialized View)
