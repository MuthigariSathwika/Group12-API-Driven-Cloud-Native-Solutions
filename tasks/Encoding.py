"""
Encoding.py  --  Task 2: Model Prep (categorical encoding)
===============================================================
Models can't consume raw strings like "Yes"/"No" -- this task demonstrates
three common encoding strategies on the Telco dataset's categorical columns:
    - One-hot encoding  : InternetService, PaymentMethod (no ordinal relationship)
    - Binary encoding    : gender, Partner, Dependents, PhoneService,
                           PaperlessBilling, Churn (naturally 2 categories)
    - Label encoding     : Contract (has a natural Month-to-month < One year
                           < Two year order)

Runnable standalone:
    python Encoding.py
"""

import logging
import os

import pandas as pd

from common import load_clean_data

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("Encoding")

DATA_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "Telco_data.csv")
CONTRACT_ORDER = ["Month-to-month", "One year", "Two year"]


def load_data(path: str = DATA_PATH) -> pd.DataFrame:
    return load_clean_data(path)


def one_hot_encode(df: pd.DataFrame, columns=("InternetService", "PaymentMethod")) -> pd.DataFrame:
    """One-hot encode nominal (unordered) categorical columns."""
    parts = []
    for column in columns:
        encoded = pd.get_dummies(df[column], prefix=column, dtype=int)
        logger.info("One-hot encoded '%s' -> %d new columns", column, encoded.shape[1])
        parts.append(encoded)
    return pd.concat(parts, axis=1)


def binary_encode(df: pd.DataFrame,
                  columns=("gender", "Partner", "Dependents", "PhoneService", "PaperlessBilling", "Churn")) -> pd.DataFrame:
    """Binary-encode simple two-category columns as 0/1."""
    out = pd.DataFrame(index=df.index)
    for col in columns:
        categories = sorted(df[col].unique())
        mapping = {categories[0]: 0, categories[1]: 1}
        out[f"{col}_binary"] = df[col].map(mapping)
        logger.info("Binary encoded '%s' using mapping %s", col, mapping)
    return out


def label_encode(df: pd.DataFrame, column: str = "Contract") -> pd.Series:
    """
    Label-encode an ordinal column using its natural order
    (Month-to-month < One year < Two year) rather than sklearn's default
    alphabetical order, which would incorrectly rank them.
    """
    mapping = {label: i for i, label in enumerate(CONTRACT_ORDER)}
    encoded = df[column].map(mapping)
    logger.info("Label encoded '%s' using order %s", column, CONTRACT_ORDER)
    return encoded.rename(f"{column}_label")


def run():
    """Entry point used both standalone and by the Prefect flow."""
    df = load_data()
    one_hot = one_hot_encode(df)
    binary = binary_encode(df)
    label = label_encode(df)

    encoded_df = pd.concat([df, one_hot, binary, label], axis=1)
    logger.info("Encoded dataframe shape: %s", encoded_df.shape)
    logger.info("Sample of encoded columns:\n%s", encoded_df.iloc[:3, -12:].to_string())
    return encoded_df


if __name__ == "__main__":
    run()
