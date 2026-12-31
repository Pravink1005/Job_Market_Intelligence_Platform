# Job Market Intelligence Platform

Databricks, PySpark, Spark SQL, Delta Lake

Supabase REST API -> Bronze (raw) -> Silver (clean, MERGE) -> Gold (aggregates) -> SQL analytics

## Setup
Create a Databricks secret scope `job-market` with keys `SUPABASE_URL` and
`NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY`. Keep all notebooks in one folder.

## Run order
1. `02_Bronze_Layer` (runs `01_Data_Exploration_Ingestion` itself)
2. `03_Silver_Layer`
3. `05_Data_Quality`
4. `04_Gold_Layer`
5. `07_SQL_Analytics`

`00_Common` holds shared functions. `06_Incremental_Merge_Test` tests the MERGE on a temporary table.

## Limitations
- The full source table is read each run; only Silver is updated incrementally.
- Jobs deleted at the source stay in Silver.

`practice_transactions/` is separate practice on transaction data. It needs a `silver_transactions` table.
