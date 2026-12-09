"""
ChiSquareTelcoExample.py  --  Task 5: Explore (statistical test)
======================================================================
Chi-square test of independence between Contract and Churn -- are these two
categorical variables associated, or independent?

Because Pearson correlation only works on numbers, this task is also how the
pipeline measures the relationship between CATEGORICAL features and the
target: it runs the same test (plus Cramer's V effect size) for every
categorical column against Churn.

Runnable standalone:
    python ChiSquareTelcoExample.py
"""

import logging
import os

import numpy as np
import pandas as pd
from scipy import stats

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("ChiSquareTelcoExample")

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")
ALPHA = 0.05


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def chi_square_test(df: pd.DataFrame, col_a: str = "Contract", col_b: str = "Churn") -> dict:
    """
    Run a chi-square test of independence on `col_a` vs `col_b`.

    Returns:
        dict: chi2 statistic, p-value, degrees of freedom, and a plain-
              English conclusion at alpha=0.05.
    """
    contingency = pd.crosstab(df[col_a], df[col_b])
    logger.info("Contingency table (%s x %s):\n%s", col_a, col_b, contingency.to_string())

    chi2, p_value, dof, expected = stats.chi2_contingency(contingency)
    conclusion = (
        f"{col_a} and {col_b} are statistically associated (reject H0)"
        if p_value < ALPHA else
        f"{col_a} and {col_b} appear independent (fail to reject H0)"
    )
    logger.info("Chi-square = %.4f, dof = %d, p-value = %.4g", chi2, dof, p_value)
    logger.info("Conclusion (alpha=%.2f): %s", ALPHA, conclusion)
    cramers_v = float(np.sqrt(chi2 / (contingency.values.sum() * (min(contingency.shape) - 1))))
    return {"chi2": chi2, "p_value": p_value, "dof": dof, "cramers_v": cramers_v, "conclusion": conclusion}


def chi_square_all(df: pd.DataFrame, target: str = "Churn") -> pd.DataFrame:
    """Chi-square p-value and Cramer's V of every categorical column vs the target."""
    rows = []
    for col in df.select_dtypes(include="object").columns:
        if col in ("customerID", target):
            continue
        contingency = pd.crosstab(df[col], df[target])
        chi2, p_value, dof, _ = stats.chi2_contingency(contingency)
        v = np.sqrt(chi2 / (contingency.values.sum() * (min(contingency.shape) - 1)))
        rows.append({"feature": col, "chi2": round(chi2, 2), "p_value": p_value, "cramers_v": round(float(v), 3)})
    table = pd.DataFrame(rows).sort_values("cramers_v", ascending=False).reset_index(drop=True)
    logger.info("Categorical features vs %s (sorted by Cramer's V):\n%s", target, table.to_string())
    return table


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    chi_square_all(df)
    return chi_square_test(df)


if __name__ == "__main__":
    run()
