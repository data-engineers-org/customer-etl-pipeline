"""
Data Quality Validation Module
================================

Runs a suite of data quality checks on the transformed customer DataFrame.
Returns True if all checks pass, False otherwise.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def check_no_null_emails(df: DataFrame) -> bool:
    """Verify that no records have null email addresses.

    The email field is our primary business key, so null values
    would break downstream joins and reporting.
    """
    null_count = df.filter(F.col("email").isNull()).count()
    if null_count > 0:
        print(f"❌ Found {null_count} records with null email")
        return False
    print("✅ No null emails found")
    return True


def check_valid_tiers(df: DataFrame) -> bool:
    """Ensure all customer tiers are in the allowed set.

    Valid tiers: platinum, gold, silver, bronze.
    Any other value indicates a transformation bug.
    """
    valid_tiers = {"platinum", "gold", "silver", "bronze"}
    # Collect distinct tier values for validation
    actual_tiers = {row.tier for row in df.select("tier").distinct().collect()}
    invalid = actual_tiers - valid_tiers

    if invalid:
        print(f"❌ Invalid tiers found: {invalid}")
        return False
    print("✅ All tiers are valid")
    return True


def check_no_duplicates(df: DataFrame) -> bool:
    """Confirm deduplication removed all duplicate emails.

    After dedup, each email should appear exactly once.
    """
    total = df.count()
    distinct = df.select("email").distinct().count()

    if total != distinct:
        print(f"❌ Duplicates remain: {total} total vs {distinct} distinct")
        return False
    print(f"✅ No duplicates: {total} unique records")
    return True


def check_record_count(df: DataFrame, min_records: int = 100) -> bool:
    """Ensure the dataset meets the minimum record threshold.

    A suspiciously low record count may indicate a data source
    issue or broken ingestion upstream.
    """
    count = df.count()
    if count < min_records:
        print(f"⚠️ Low record count: {count} (expected >= {min_records})")
        return False
    print(f"✅ Record count OK: {count}")
    return True


def run_quality_checks(df: DataFrame) -> bool:
    """Execute all data quality checks and return overall pass/fail.

    All individual checks must pass for the overall result to be True.
    """
    results = [
        check_no_null_emails(df),
        check_valid_tiers(df),
        check_no_duplicates(df),
        check_record_count(df),
    ]

    # Overall pass requires every individual check to succeed
    passed = all(results)
    status = "PASSED" if passed else "FAILED"
    print(f"\n📊 Data Quality: {status} ({sum(results)}/{len(results)} checks)")
    return passed
