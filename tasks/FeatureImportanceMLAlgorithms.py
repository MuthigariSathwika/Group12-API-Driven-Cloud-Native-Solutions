"""
FeatureImportanceMLAlgorithms.py  --  Task 9: Model (train + evaluate)
============================================================================
Trains a Decision Tree and a Random Forest classifier to predict Churn from
all 19 customer features (demographics, services, account details, charges),
then reports and plots feature importances for both models -- the "which
factors actually drive churn" payoff of the whole pipeline.

Saves:
    output/dt_feature_importance.png
    output/rf_feature_importance.png

Runnable standalone:
    python FeatureImportanceMLAlgorithms.py
"""

import logging
import os

import matplotlib
matplotlib.use("Agg")  # headless backend -- required for non-interactive/orchestrated runs
import matplotlib.pyplot as plt
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import LabelEncoder
from sklearn.tree import DecisionTreeClassifier

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("FeatureImportanceMLAlgorithms")

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_PATH = os.path.join(HERE, "..", "data", "Telco_data.csv")
OUTPUT_DIR = os.path.join(HERE, "..", "output")
os.makedirs(OUTPUT_DIR, exist_ok=True)

TARGET = "Churn"
DROP_COLUMNS = ["customerID", TARGET]
RANDOM_STATE = 42


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def prepare_features(df: pd.DataFrame):
    """
    Label-encode all categorical feature columns (and the target) so both
    tree-based models can consume them. Returns (X, y, feature_names).
    """
    encoded = df.drop(columns=DROP_COLUMNS).copy()
    for col in encoded.select_dtypes(include="object").columns:
        encoded[col] = LabelEncoder().fit_transform(encoded[col])
    y = LabelEncoder().fit_transform(df[TARGET])
    logger.info("Prepared feature matrix: %s, target classes: %s", encoded.shape, df[TARGET].unique().tolist())
    return encoded, y, list(encoded.columns)


def train_and_get_importances(X, y, feature_names):
    """
    Train a Decision Tree and a Random Forest on an 80/20 split and
    return each model's feature_importances_ as a sorted Series.
    """
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=RANDOM_STATE, stratify=y
    )

    dt = DecisionTreeClassifier(random_state=RANDOM_STATE, max_depth=6)
    dt.fit(X_train, y_train)
    dt_acc = dt.score(X_test, y_test)
    dt_importances = pd.Series(dt.feature_importances_, index=feature_names).sort_values(ascending=False)
    logger.info("Decision Tree test accuracy: %.3f", dt_acc)
    logger.info("Decision Tree feature importances:\n%s", dt_importances.to_string())

    rf = RandomForestClassifier(random_state=RANDOM_STATE, n_estimators=200, max_depth=8)
    rf.fit(X_train, y_train)
    rf_acc = rf.score(X_test, y_test)
    rf_importances = pd.Series(rf.feature_importances_, index=feature_names).sort_values(ascending=False)
    logger.info("Random Forest test accuracy: %.3f", rf_acc)
    logger.info("Random Forest feature importances:\n%s", rf_importances.to_string())

    return dt_importances, rf_importances


def save_importance_plot(importances: pd.Series, title: str, filename: str) -> str:
    """Bar chart of feature importances, saved to output/."""
    plt.figure(figsize=(8, 7))
    importances.sort_values().plot(kind="barh", color="teal")
    plt.title(title)
    plt.xlabel("Importance")
    plt.tight_layout()
    path = os.path.join(OUTPUT_DIR, filename)
    plt.savefig(path)
    plt.close()
    logger.info("Saved %s", path)
    return path


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    X, y, feature_names = prepare_features(df)
    dt_importances, rf_importances = train_and_get_importances(X, y, feature_names)
    save_importance_plot(dt_importances, "Decision Tree - Feature Importance", "dt_feature_importance.png")
    save_importance_plot(rf_importances, "Random Forest - Feature Importance", "rf_feature_importance.png")
    return {
        "decision_tree_top_feature": dt_importances.idxmax(),
        "random_forest_top_feature": rf_importances.idxmax(),
    }


if __name__ == "__main__":
    run()
