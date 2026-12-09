"""
PearsonCorrelation.py  --  Task 7: Explore (bivariate correlation)
========================================================================
Computes the Pearson correlation coefficient between tenure and TotalCharges
-- do longer-standing customers accumulate higher bills? It also reports the
correlation of each numeric feature with the churn flag (point-biserial,
which is Pearson's r with a 0/1 variable).

Runnable standalone:
    python PearsonCorrelation.py
"""

import logging
import os

import pandas as pd
from scipy import stats

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("PearsonCorrelation")

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def _interpret(r: float) -> str:
    """Return a plain-English strength label for a correlation coefficient."""
    magnitude = abs(r)
    if magnitude < 0.1:
        strength = "negligible"
    elif magnitude < 0.3:
        strength = "weak"
    elif magnitude < 0.5:
        strength = "weak-to-moderate"
    elif magnitude < 0.7:
        strength = "moderate"
    else:
        strength = "strong"
    direction = "positive" if r >= 0 else "negative"
    return f"{strength} {direction}"


def pearson_correlation(df: pd.DataFrame, col_a: str = "tenure", col_b: str = "TotalCharges") -> dict:
    """
    Compute the Pearson correlation coefficient (r) and p-value between
    two numeric columns.

    Returns:
        dict: r, p-value, and a plain-English interpretation.
    """
    r, p_value = stats.pearsonr(df[col_a], df[col_b])
    interpretation = _interpret(r)
    logger.info("Pearson r(%s, %s) = %.4f (p=%.4g) -> %s correlation", col_a, col_b, r, p_value, interpretation)
    return {"r": r, "p_value": p_value, "interpretation": interpretation}


def correlation_with_churn(df: pd.DataFrame) -> dict:
    """Pearson r of each numeric feature vs the 0/1 churn flag."""
    flag = (df["Churn"] == "Yes").astype(int)
    out = {}
    for col in ("tenure", "MonthlyCharges", "TotalCharges", "SeniorCitizen"):
        r, p = stats.pearsonr(df[col], flag)
        out[col] = r
        logger.info("Pearson r(%s, Churn) = %.4f (p=%.4g) -> %s correlation", col, r, p, _interpret(r))
    return out


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    correlation_with_churn(df)
    return pearson_correlation(df)


if __name__ == "__main__":
    run()
