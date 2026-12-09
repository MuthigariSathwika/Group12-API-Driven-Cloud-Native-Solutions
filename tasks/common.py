"""
common.py  --  Shared loader for the Telco churn dataset
==========================================================
Every task script reads the same CSV. The Telco dataset has one data-quality
quirk: `TotalCharges` is stored as text and holds blank strings for brand-new
customers (tenure = 0). This helper converts it to a number and fills the
resulting NaNs in numeric columns with the column median, so each task script
can still be run standalone on clean data.

BasicStats.py performs the same steps *verbosely* (it logs the before/after
missing-value counts for the assignment's pre-processing requirement).
"""

import os

import pandas as pd

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")


def load_clean_data(path: str = DATA_PATH) -> pd.DataFrame:
    """Load the CSV, fix TotalCharges' dtype and impute numeric NaNs (median)."""
    df = pd.read_csv(path)
    df["TotalCharges"] = pd.to_numeric(df["TotalCharges"], errors="coerce")
    for col in df.select_dtypes(include="number").columns:
        if df[col].isnull().any():
            df[col] = df[col].fillna(df[col].median())
    return df
