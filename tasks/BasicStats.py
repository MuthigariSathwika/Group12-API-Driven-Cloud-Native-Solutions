"""
BasicStats.py  --  Task 1: Obtain + Scrub
=============================================
First stop in the OSEMN process (Obtain, Scrub, Explore, Model, iNterpret).
Activity 1.3 -- loads the raw Telco churn dataset and reports shape, summary
statistics, data types and missing-value counts, then IMPUTES missing numeric
values (median) -- the "is this data clean enough to proceed" checkpoint.

Telco quirk: `TotalCharges` is read as text (blank strings for customers with
tenure = 0), so the missing values are invisible until it is converted to a
number. This task shows that step explicitly.

Runnable standalone:
    python BasicStats.py
Or as a Prefect task inside flows/workflow_telco.py.
"""

import logging
import os

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("BasicStats")

# Resolve the data path relative to this file so it works whether run
# directly (`python BasicStats.py` from tasks/) or imported by the flow.
DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    """Load the raw Telco dataset from CSV."""
    df = pd.read_csv(path)
    logger.info("Loaded dataset from %s", path)
    return df


def basic_stats(df: pd.DataFrame) -> dict:
    """
    Compute and log the core "is this data clean" checks, impute missing
    numeric values with the column median and re-check.

    Returns:
        dict: summary stats, useful if this task's result is consumed
              by a later step.
    """
    logger.info("Dataset shape: %s rows x %s columns", df.shape[0], df.shape[1])
    logger.info("Column dtypes (as loaded):\n%s", df.dtypes.to_string())

    # TotalCharges arrives as text; convert so blanks become NaN (detectable).
    df = df.copy()
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce")
    logger.info("Converted 'TotalCharges' to numeric -> dtype now %s", df["TotalCharges"].dtype)

    missing_before = df.isnull().sum()
    logger.info("Missing values per column (before imputation):\n%s", missing_before.to_string())

    # Impute missing numeric values with the median
    for col in df.select_dtypes(include="number").columns:
        n_missing = int(df[col].isnull().sum())
        if n_missing:
            median = df[col].median()
            df[col] = df[col].fillna(median)
            logger.info("Imputed %d missing value(s) in '%s' with median = %s", n_missing, col, median)

    missing_after = df.isnull().sum()
    logger.info("Missing values per column (after imputation):\n%s", missing_after.to_string())
    logger.info("Duplicate rows: %d", int(df.duplicated().sum()))
    logger.info("Final column dtypes:\n%s", df.dtypes.to_string())
    logger.info("Summary statistics (numeric columns):\n%s", df.describe().to_string())
    logger.info("Summary statistics (categorical columns):\n%s", df.describe(include="object").to_string())

    return {
        "shape": df.shape,
        "missing_before": int(missing_before.sum()),
        "missing_after": int(missing_after.sum()),
        "dtypes": df.dtypes.astype(str).to_dict(),
    }


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    return basic_stats(df)


if __name__ == "__main__":
    run()
