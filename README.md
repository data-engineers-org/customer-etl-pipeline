# Customer ETL Pipeline

PySpark ETL pipeline that processes customer data from raw ingestion through
to curated Delta tables for the analytics team.

## Policy Violations (for demo purposes)

- **Policy 1**: Uses `SparkSession.builder.getOrCreate()` instead of receiving `spark` as a parameter
- **Policy 3**: `transform_customers.py` has insufficient code comments
