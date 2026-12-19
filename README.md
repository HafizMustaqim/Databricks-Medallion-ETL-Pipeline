# End-to-End Medallion ETL Pipeline on Databricks

Built in Databricks Free Edition using Lakeflow / Spark Declarative Pipelines and Delta Lake.

## Architecture
`transactions` (Delta Source) -> `transactions_silver` (Streaming Table, 6 expectations) -> `daily_transactions_gold` (Materialized View)

Architected and automated an end-to-end medallion ETL pipeline on Databricks Free Edition using Lakeflow / Spark Declarative Pipelines, Delta Lake, and Databricks Jobs. Ingested raw CSV transaction batches into transactions, enforced 6 automated data quality expectations inside a transactions_silver streaming table, and modeled daily revenue and customer KPIs in a daily_transactions_gold materialized view. Configured automated job triggers to run the pipeline whenever new data arrives, delivering a zero-cost, cloud-agnostic workflow without paid external storage lock-in.
