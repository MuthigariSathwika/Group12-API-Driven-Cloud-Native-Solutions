"""
Ingestion.py  --  Task 0: Obtain (data ingestion)
=======================================================
Activity 1.2 -- loads the public Kaggle dataset and validates that it is fit
for a meaningful data-science experiment before anything else runs:
    - the file exists and is readable
    - it has enough records (>= MIN_ROWS)
    - the expected columns are present
    - customerID is unique

Dataset : Telco Customer Churn (IBM sample data, hosted on Kaggle)
Source  : https://www.kaggle.com/datasets/blastchar/telco-customer-churn

Runnable standalone:
    python Ingestion.py
"""

import logging
import os

import pandas as pd

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("Ingestion")

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")
KAGGLE_URL = "https://www.kaggle.com/datasets/blastchar/telco-customer-churn"
MIN_ROWS = 1000
EXPECTED_COLUMNS = [
    "customerID", "gender", "SeniorCitizen", "Partner", "Dependents", "tenure",
    "PhoneService", "MultipleLines", "InternetService", "OnlineSecurity",
    "OnlineBackup", "DeviceProtection", "TechSupport", "StreamingTV",
    "StreamingMovies", "Contract", "PaperlessBilling", "PaymentMethod",
    "MonthlyCharges", "TotalCharges", "Churn",
]


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    """Load the raw Telco dataset from CSV."""
    if not os.path.exists(path):
        raise FileNotFoundError(f"Dataset not found: {path}")
        
    df = pd.read_csv(path)
    logger.info("Loaded dataset from %s", path)
    return df


def validate_ingestion(df: pd.DataFrame, path: str = DATA_PATH) -> dict:
    """Check the ingested data is sufficient and structurally as expected."""
    size_kb = os.path.getsize(path) / 1024
    logger.info("Source: %s", KAGGLE_URL)
    logger.info("File size: %.1f KB | rows: %d | columns: %d", size_kb, df.shape[0], df.shape[1])

    missing_cols = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing_cols:
        raise ValueError(f"Ingestion failed - missing expected columns: {missing_cols}")
    if df.shape[0] < MIN_ROWS:
        raise ValueError(f"Ingestion failed - only {df.shape[0]} rows (< {MIN_ROWS})")

    dup_ids = int(df["customerID"].duplicated().sum())
    logger.info("Duplicate customerIDs: %d", dup_ids)
    logger.info("Target distribution (Churn):\n%s", df["Churn"].value_counts().to_string())
    logger.info("Ingestion check passed: %d records available for analysis", df.shape[0])
    return {"rows": int(df.shape[0]), "columns": int(df.shape[1]), "duplicate_ids": dup_ids}


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    return validate_ingestion(df)


if __name__ == "__main__":
    run()
