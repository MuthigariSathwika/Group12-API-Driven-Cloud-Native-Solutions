"""
CorrelationCoefficient.py  --  Task 6: Explore (correlation matrix)
=========================================================================
Computes the full correlation matrix across numeric columns (tenure,
MonthlyCharges, TotalCharges, SeniorCitizen and the 0/1 churn flag) and
renders it as a heatmap saved to output/correlation_heatmap.png.

Runnable standalone:
    python CorrelationCoefficient.py
"""

import logging
import os

import matplotlib
matplotlib.use("Agg")  # headless backend -- required for non-interactive/orchestrated runs
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("CorrelationCoefficient")

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(HERE, "..", "data", "Telco_data.csv")
OUTPUT_DIR = os.path.join(HERE, "..", "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def correlation_matrix(df: pd.DataFrame) -> pd.DataFrame:
    """Compute the Pearson correlation matrix across numeric columns (+ churn flag)."""
    numeric_df = df.select_dtypes(include="number").copy()
    numeric_df["ChurnFlag"] = (df["Churn"] == "Yes").astype(int)
    corr = numeric_df.corr()
    logger.info("Correlation matrix:\n%s", corr.to_string())
    logger.info("Correlation with churn:\n%s", corr["ChurnFlag"].drop("ChurnFlag").sort_values().to_string())
    return corr


def save_heatmap(corr: pd.DataFrame, filename: str = "correlation_heatmap.png") -> str:
    """Render and save the correlation matrix as a heatmap image."""
    plt.figure(figsize=(8, 6))
    sns.heatmap(corr, annot=True, cmap="coolwarm", fmt=".2f", square=True)
    plt.title("Correlation Heatmap - Telco Churn Dataset (numeric columns)")
    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, filename)
    plt.savefig(path)
    plt.close()
    logger.info("Saved correlation heatmap to %s", path)
    return path


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    corr = correlation_matrix(df)
    save_heatmap(corr)
    return corr


if __name__ == "__main__":
    run()
