"""
Visualization.py  --  Task 8: Explore (visual analysis)
=============================================================
Generates the exploratory plots (univariate + bivariate):
    - univariate_numeric.png                  Histograms of tenure / MonthlyCharges / TotalCharges
    - churn_countplot.png                     Univariate: target distribution
    - boxplot_tenure.png                      Bivariate: tenure distribution by Churn
    - scatter_tenure_monthlycharges.png       Bivariate: tenure vs MonthlyCharges, coloured by Churn
    - facetgrid_tenure_contract_churn.png     tenure distribution, faceted by Contract and Churn
    - churn_rate_by_category.png              Bivariate: churn % by Contract / InternetService / PaymentMethod
    - scatter_plot.png                        MonthlyCharges vs tenure with trend line

All figures are saved to output/ using a headless Matplotlib backend so
this runs cleanly inside a Prefect task (no display required).

Runnable standalone:
    python Visualization.py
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
logger = logging.getLogger("Visualization")

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(HERE, "..", "data", "Telco_data.csv")
OUTPUT_DIR = os.path.join(HERE, "..", "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def _save(path_name: str) -> str:
    path = os.path.join(OUTPUT_DIR, path_name)
    plt.savefig(path)
    plt.close("all")
    logger.info("Saved %s", path)
    return path


def save_univariate(df: pd.DataFrame, filename: str = "univariate_numeric.png") -> str:
    """Histogram + KDE of each numeric feature."""
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, ["tenure", "MonthlyCharges", "TotalCharges"]):
        sns.histplot(df[col], kde=True, ax=ax, color="steelblue")
        ax.set_title(f"Distribution of {col}")
    plt.tight_layout()
    return _save(filename)


def save_countplot(df: pd.DataFrame, filename: str = "churn_countplot.png") -> str:
    """Univariate view of the target variable."""
    plt.figure(figsize=(5, 4))
    sns.countplot(data=df, x="Churn", hue="Churn", legend=False)
    plt.title("Churn Distribution")
    plt.tight_layout()
    return _save(filename)


def save_boxplot(df: pd.DataFrame, filename: str = "boxplot_tenure.png") -> str:
    """Boxplot of tenure distribution across Churn groups."""
    plt.figure(figsize=(7, 5))
    sns.boxplot(data=df, x="Churn", y="tenure", hue="Churn", legend=False, order=["No", "Yes"])
    plt.title("Tenure Distribution by Churn")
    plt.tight_layout()
    return _save(filename)


def save_scatter(df: pd.DataFrame, filename: str = "scatter_tenure_monthlycharges.png") -> str:
    """Scatter plot of tenure vs MonthlyCharges, coloured by Churn."""
    plt.figure(figsize=(7, 5))
    sns.scatterplot(data=df, x="tenure", y="MonthlyCharges", hue="Churn", alpha=0.5)
    plt.title("Tenure vs Monthly Charges")
    plt.tight_layout()
    return _save(filename)


def save_facetgrid(df: pd.DataFrame, filename: str = "facetgrid_tenure_contract_churn.png") -> str:
    """Facet grid: tenure distribution split by Contract (rows) x Churn (cols)."""
    grid = sns.FacetGrid(df, row="Contract", col="Churn", margin_titles=True, height=2.5)
    grid.map(sns.histplot, "tenure", bins=15, color="steelblue")
    grid.figure.suptitle("Tenure Distribution by Contract and Churn", y=1.03)
    path = os.path.join(OUTPUT_DIR, filename)
    grid.savefig(path)
    plt.close("all")
    logger.info("Saved %s", path)
    return path


def save_churn_rate_by_category(df: pd.DataFrame, filename: str = "churn_rate_by_category.png") -> str:
    """Churn percentage for each level of three key categorical features."""
    fig, axes = plt.subplots(1, 3, figsize=(16, 4.5))
    flag = (df["Churn"] == "Yes").astype(int)
    for ax, col in zip(axes, ["Contract", "InternetService", "PaymentMethod"]):
        rate = flag.groupby(df[col]).mean().mul(100).sort_values()
        rate.plot(kind="barh", ax=ax, color="indianred")
        ax.set_title(f"Churn % by {col}")
        ax.set_xlabel("Churn rate (%)")
        logger.info("Churn %% by %s:\n%s", col, rate.round(1).to_string())
    plt.tight_layout()
    return _save(filename)


def save_extra_scatter(df: pd.DataFrame, filename: str = "scatter_plot.png") -> str:
    """Additional scatter plot (tenure vs MonthlyCharges, with trend line, no hue)."""
    plt.figure(figsize=(7, 5))
    sns.regplot(data=df, x="tenure", y="MonthlyCharges", scatter_kws={"alpha": 0.3})
    plt.title("Tenure vs Monthly Charges (with trend line)")
    plt.tight_layout()
    return _save(filename)


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    save_univariate(df)
    save_countplot(df)
    save_boxplot(df)
    save_scatter(df)
    save_facetgrid(df)
    save_churn_rate_by_category(df)
    save_extra_scatter(df)
    return {"output_dir": OUTPUT_DIR}


if __name__ == "__main__":
    run()
