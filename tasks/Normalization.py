"""
Normalization.py  --  Task 3: Model Prep (feature scaling)
================================================================
Rescales the numeric columns (tenure, MonthlyCharges, TotalCharges) into
[0, 1] via Min-Max normalization, so none of them dominates distance-based or
gradient-based models purely because of its raw magnitude (TotalCharges runs
into the thousands, tenure only to 72).

Runnable standalone:
    python Normalization.py
"""

import logging
import os

import pandas as pd
from sklearn.preprocessing import MinMaxScaler

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("Normalization")

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")
NUMERIC_COLUMNS = ["tenure", "MonthlyCharges", "TotalCharges"]


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def normalize_columns(df: pd.DataFrame, columns=NUMERIC_COLUMNS) -> pd.DataFrame:
    """
    Apply Min-Max scaling to each of `columns`, adding a new
    `<column>_normalized` column so the original values are preserved for
    reference/plots.
    """
    df = df.copy()
    for column in columns:
        scaler = MinMaxScaler()
        df[f"{column}_normalized"] = scaler.fit_transform(df[[column]])
        logger.info(
            "Normalized '%s': original range [%s, %s] -> scaled range [%.2f, %.2f]",
            column, df[column].min(), df[column].max(),
            df[f"{column}_normalized"].min(), df[f"{column}_normalized"].max(),
        )
    return df


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    normalized_df = normalize_columns(df)
    cols = [c for column in NUMERIC_COLUMNS for c in (column, f"{column}_normalized")]
    logger.info("Sample:\n%s", normalized_df[cols].head(5).to_string())
    return normalized_df


if __name__ == "__main__":
    run()
