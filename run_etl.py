"""
Customer ETL Pipeline — Main Entry Point
=========================================

Orchestrates the full ETL pipeline for customer data processing.
Reads raw data, applies transformations, and writes to Delta tables.

⚠️  POLICY 1 VIOLATION: This file creates a global SparkSession
    using SparkSession.builder.getOrCreate() instead of receiving
    the session as a parameter.
"""

from pyspark.sql import SparkSession

from transform_customers import transform_customer_records
from validate_quality import run_quality_checks


# Policy 1 violation: global SparkSession creation
spark = SparkSession.builder \
    .appName("CustomerETL") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .getOrCreate()


def load_raw_customers(config: dict):
    """Load raw customer records from the configured source.

    Args:
        config: Dictionary containing 'raw_path' key with source location.

    Returns:
        DataFrame of raw customer records.
    """
    # Read from the configured raw data location
    return spark.read.format("delta").load(config["raw_path"])


def write_curated_customers(df, config: dict):
    """Write transformed customer data to the curated Delta table.

    Args:
        df: Transformed customer DataFrame.
        config: Dictionary containing 'curated_path' key.
    """
    # Persist to the curated zone as a Delta table
    output_path = config["curated_path"]
    df.write.format("delta").mode("overwrite").save(output_path)


def run_pipeline(config: dict):
    """Execute the full customer ETL pipeline.

    Steps:
        1. Load raw customer data from source
        2. Apply business transformations
        3. Run data quality checks
        4. Write to curated Delta table
    """
    # Step 1: ingest raw data
    raw_df = load_raw_customers(config)

    # Step 2: apply transformations
    transformed_df = transform_customer_records(raw_df)

    # Step 3: validate data quality
    quality_passed = run_quality_checks(transformed_df)
    if not quality_passed:
        raise RuntimeError("Data quality checks failed — aborting pipeline")

    # Step 4: write to curated layer
    write_curated_customers(transformed_df, config)

    # Log summary metrics
    count = transformed_df.count()
    print(f"✅ Pipeline complete: {count} customer records processed")


if __name__ == "__main__":
    # Load configuration from environment
    import os
    pipeline_config = {
        "raw_path": os.environ["CUSTOMER_RAW_PATH"],
        "curated_path": os.environ["CUSTOMER_CURATED_PATH"],
    }
    run_pipeline(pipeline_config)
