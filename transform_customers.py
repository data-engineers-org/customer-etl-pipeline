"""
Customer Record Transformations
================================

Business logic for cleaning and transforming raw customer data.

⚠️  POLICY 3 VIOLATION: This file intentionally has very few comments
    relative to its code line count, to demonstrate the comment ratio check.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def standardize_names(df: DataFrame) -> DataFrame:
    df = df.withColumn("first_name", F.initcap(F.trim(F.col("first_name"))))
    df = df.withColumn("last_name", F.initcap(F.trim(F.col("last_name"))))
    df = df.withColumn(
        "full_name",
        F.concat(F.col("first_name"), F.lit(" "), F.col("last_name"))
    )
    return df


def normalize_phone_numbers(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "phone_clean",
        F.regexp_replace(F.col("phone"), r"[^\d]", "")
    )
    df = df.withColumn(
        "phone_formatted",
        F.when(
            F.length(F.col("phone_clean")) == 10,
            F.concat(
                F.lit("("),
                F.substring(F.col("phone_clean"), 1, 3),
                F.lit(") "),
                F.substring(F.col("phone_clean"), 4, 3),
                F.lit("-"),
                F.substring(F.col("phone_clean"), 7, 4)
            )
        ).otherwise(F.col("phone"))
    )
    df = df.drop("phone_clean")
    return df


def classify_customer_tier(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "tier",
        F.when(F.col("lifetime_value") >= 10000, F.lit("platinum"))
        .when(F.col("lifetime_value") >= 5000, F.lit("gold"))
        .when(F.col("lifetime_value") >= 1000, F.lit("silver"))
        .otherwise(F.lit("bronze"))
    )
    return df


def deduplicate_records(df: DataFrame) -> DataFrame:
    from pyspark.sql.window import Window
    window = Window.partitionBy("email").orderBy(F.col("updated_at").desc())
    df = df.withColumn("row_num", F.row_number().over(window))
    df = df.filter(F.col("row_num") == 1).drop("row_num")
    return df


def add_processing_metadata(df: DataFrame) -> DataFrame:
    df = df.withColumn("processed_at", F.current_timestamp())
    df = df.withColumn("etl_version", F.lit("2.1.0"))
    df = df.withColumn("source_system", F.lit("crm"))
    return df


def filter_valid_emails(df: DataFrame) -> DataFrame:
    email_pattern = r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$"
    df = df.filter(F.col("email").rlike(email_pattern))
    return df


def calculate_customer_age(df: DataFrame) -> DataFrame:
    df = df.withColumn(
        "age_days",
        F.datediff(F.current_date(), F.col("created_at"))
    )
    df = df.withColumn("age_years", F.round(F.col("age_days") / 365.25, 1))
    return df


def standardize_addresses(df: DataFrame) -> DataFrame:
    df = df.withColumn("state", F.upper(F.trim(F.col("state"))))
    df = df.withColumn("zip_code", F.lpad(F.col("zip_code"), 5, "0"))
    df = df.withColumn("city", F.initcap(F.trim(F.col("city"))))
    df = df.withColumn("country", F.coalesce(F.col("country"), F.lit("US")))
    return df


def transform_customer_records(df: DataFrame) -> DataFrame:
    df = standardize_names(df)
    df = normalize_phone_numbers(df)
    df = filter_valid_emails(df)
    df = deduplicate_records(df)
    df = classify_customer_tier(df)
    df = calculate_customer_age(df)
    df = standardize_addresses(df)
    df = add_processing_metadata(df)
    return df
