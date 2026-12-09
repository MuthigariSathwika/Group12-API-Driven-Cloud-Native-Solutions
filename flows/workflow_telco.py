"""
workflow_telco.py  --  Main Prefect Flow
================================================
Wraps the 10 standalone task scripts in tasks/ as Prefect @task units and
sequences them inside a single @flow, main_flow(). This is what turns
"10 scripts I have to remember to run in order" into a real, orchestrated,
observable, schedulable DataOps pipeline.

DataOps principle: orchestration logic (this file) lives separately from
analysis logic (tasks/*.py) -- each task script is still independently
runnable and testable on its own.

Run once, locally:
    python -c "from workflow_telco import main_flow; main_flow()"

Serve as a long-running scheduled process (polls/runs every 2 minutes,
visible in the local Prefect UI or Prefect Cloud):
    python workflow_telco.py
"""

import os
import sys

# Make the sibling tasks/ package importable regardless of the current
# working directory this file is launched from.
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "tasks"))

from prefect import flow, task, get_run_logger

import Ingestion
import BasicStats
import Encoding
import Normalization
import Binning
import ChiSquareTelcoExample
import CorrelationCoefficient
import PearsonCorrelation
import Visualization
import FeatureImportanceMLAlgorithms


@task(name="ingestion", retries=1, retry_delay_seconds=5)
def run_ingestion():
    """Prefect task wrapper: Obtain (load + validate the Kaggle dataset)."""
    logger = get_run_logger()
    logger.info("Running Ingestion task...")
    result = Ingestion.run()
    logger.info("Ingestion complete: %s", result)
    return result


@task(name="basic-stats", retries=1, retry_delay_seconds=5)
def run_basic_stats():
    """Prefect task wrapper: Scrub checkpoint (stats, dtypes, missing values, imputation)."""
    logger = get_run_logger()
    logger.info("Running BasicStats task...")
    result = BasicStats.run()
    logger.info("BasicStats complete: %s", result)
    return result


@task(name="encoding")
def run_encoding():
    """Prefect task wrapper: categorical encoding."""
    logger = get_run_logger()
    logger.info("Running Encoding task...")
    result = Encoding.run()
    logger.info("Encoding complete: shape=%s", result.shape)
    return result


@task(name="normalization")
def run_normalization():
    """Prefect task wrapper: Min-Max normalization of numeric columns."""
    logger = get_run_logger()
    logger.info("Running Normalization task...")
    result = Normalization.run()
    logger.info("Normalization complete: shape=%s", result.shape)
    return result


@task(name="binning")
def run_binning():
    """Prefect task wrapper: tenure distance + frequency binning."""
    logger = get_run_logger()
    logger.info("Running Binning task...")
    result = Binning.run()
    logger.info("Binning complete: shape=%s", result.shape)
    return result


@task(name="chi-square-test")
def run_chi_square():
    """Prefect task wrapper: Contract vs Churn independence test (+ all categoricals)."""
    logger = get_run_logger()
    logger.info("Running ChiSquareTelcoExample task...")
    result = ChiSquareTelcoExample.run()
    logger.info("Chi-square complete: %s", result["conclusion"])
    return result


@task(name="correlation-matrix")
def run_correlation():
    """Prefect task wrapper: full correlation matrix + heatmap."""
    logger = get_run_logger()
    logger.info("Running CorrelationCoefficient task...")
    result = CorrelationCoefficient.run()
    logger.info("Correlation matrix complete")
    return result


@task(name="pearson-correlation")
def run_pearson():
    """Prefect task wrapper: tenure vs TotalCharges Pearson correlation."""
    logger = get_run_logger()
    logger.info("Running PearsonCorrelation task...")
    result = PearsonCorrelation.run()
    logger.info("Pearson correlation complete: r=%.4f (%s)", result["r"], result["interpretation"])
    return result


@task(name="visualization")
def run_visualization():
    """Prefect task wrapper: univariate + bivariate plots."""
    logger = get_run_logger()
    logger.info("Running Visualization task...")
    result = Visualization.run()
    logger.info("Visualization complete: plots saved to %s", result["output_dir"])
    return result


@task(name="feature-importance")
def run_feature_importance():
    """Prefect task wrapper: Decision Tree + Random Forest training/eval."""
    logger = get_run_logger()
    logger.info("Running FeatureImportanceMLAlgorithms task...")
    result = FeatureImportanceMLAlgorithms.run()
    logger.info(
        "Feature importance complete: DT top=%s, RF top=%s",
        result["decision_tree_top_feature"], result["random_forest_top_feature"],
    )
    return result


@flow(name="telco-churn-dataops-pipeline", log_prints=True)
def main_flow():
    """
    Orchestrates the full Telco churn DataOps pipeline end to end:

        Ingestion -> BasicStats -> Encoding -> Normalization -> Binning
            -> ChiSquare -> Correlation -> PearsonCorrelation -> Visualization
            -> FeatureImportance (Decision Tree + Random Forest)

    Each step is a plain, sequential Python function call -- Prefect
    tracks each as a task run automatically, no manual dependency
    wiring required.
    """
    logger = get_run_logger()
    logger.info("Starting Telco churn DataOps pipeline")

    run_ingestion()
    run_basic_stats()
    run_encoding()
    run_normalization()
    run_binning()
    run_chi_square()
    run_correlation()
    run_pearson()
    run_visualization()
    run_feature_importance()

    logger.info("Telco churn DataOps pipeline complete")

if __name__ == "__main__":
    # Serve the flow as a long-running process on a schedule (matches
    # the interval declared in prefect.yaml for Cloud deployments).
    main_flow.serve(name="telco-dataops-test2", interval=120)
