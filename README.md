# End-to-End Medallion ETL Pipeline on Databricks

Built in Databricks Free Edition using Lakeflow / Spark Declarative Pipelines and Delta Lake.

## Architecture
`transactions` (Delta Source) -> `transactions_silver` (Streaming Table, 6 expectations) -> `daily_transactions_gold` (Materialized View)

## Screenshots
![Pipeline Graph](pipeline_graph.png)
![Catalog Tree](Catalog%20Tree.png)
![Gold Table Output](daily_transactions_gold_sample.png)
