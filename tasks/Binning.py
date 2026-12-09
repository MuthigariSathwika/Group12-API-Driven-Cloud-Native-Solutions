"""
Binning.py  --  Task 4: Feature Engineering
================================================
Buckets the continuous tenure column (months as a customer) two ways:
    - Distance (equal-width) binning : pd.cut     -> bins of equal tenure range
    Consider a dataset: [2, 4, 6, 8, 10, 12, 14, 16] with 4 bins:
    Min = 2, Max = 16, Width = (16-2)/4 = 3.5
    Bins: [2,5.5), [5.5,9), [9,12.5), [12.5,16]

    - Frequency (equal-depth) binning: pd.qcut    -> bins with ~equal counts
    Using the same dataset [2, 4, 6, 8, 10, 12, 14, 16] with 4 bins:
    Each bin should contain 2 values (8 values / 4 bins).
    Bins: [2,4], [6,8], [10,12], [14,16]

It also logs the churn rate inside every bin, which is the business payoff of
binning here (do newer customers churn more?).

Runnable standalone:
    python Binning.py
"""

import logging
import os

import pandas as pd

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("Binning")

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")
N_BINS = 5


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def distance_binning(df: pd.DataFrame, column: str = "tenure", bins: int = N_BINS) -> pd.Series:
    """Equal-width ("distance") binning -- each bin spans the same tenure range."""
    result = pd.cut(df[column], bins=bins)
    logger.info("Distance (equal-width) bin counts for '%s':\n%s", column, result.value_counts().sort_index().to_string())
    return result.rename(f"{column}_bins_dist")


def frequency_binning(df: pd.DataFrame, column: str = "tenure", bins: int = N_BINS) -> pd.Series:
    """Equal-depth ("frequency") binning -- each bin holds ~the same row count."""
    result = pd.qcut(df[column], q=bins, duplicates="drop")
    logger.info("Frequency (equal-depth) bin counts for '%s':\n%s", column, result.value_counts().sort_index().to_string())
    return result.rename(f"{column}_bins_freq")


def churn_rate_by_bin(df: pd.DataFrame, bins: pd.Series) -> pd.Series:
    """Churn % inside each bin."""
    rate = (df["Churn"] == "Yes").groupby(bins, observed=True).mean().mul(100).round(1)
    logger.info("Churn rate (%%) by '%s':\n%s", bins.name, rate.to_string())
    return rate


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    bins_dist = distance_binning(df)
    bins_freq = frequency_binning(df)
    churn_rate_by_bin(df, bins_dist)
    churn_rate_by_bin(df, bins_freq)
    result = pd.concat([df, bins_dist, bins_freq], axis=1)
    return result


if __name__ == "__main__":
    run()
