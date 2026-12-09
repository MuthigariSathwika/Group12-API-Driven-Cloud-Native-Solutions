# Telco Churn DataOps Pipeline

This project provides a Telco Customer Churn analysis pipeline with:

- standalone scripts in `tasks/`;
- Prefect orchestration in `flows/workflow_telco.py`;
- Prefect Cloud REST API helpers and a FastAPI wrapper;
- generated charts in `output/`.

## Dataset

The source dataset is available on Kaggle: https://www.kaggle.com/datasets/blastchar/telco-customer-churn


## Project Layout

```text
data/Telco_data.csv       Dataset
tasks/                    Standalone data-processing and analysis scripts
flows/workflow_telco.py   Prefect flow with a 120-second schedule
flows/flowAPI.py          Flow details and recent runs
flows/deploymentAPI.py    Deployment details
flows/apiTests.py         Prefect API status-code checks
flows/main.py             FastAPI endpoints and Swagger UI
```

## Setup

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Run commands from the repository root. Prefect Cloud API variables are read from environment variables or a local `.env` file:

```text
PREFECT_API_KEY
PREFECT_ACCOUNT_ID
PREFECT_WORKSPACE_ID
PREFECT_FLOW_ID
PREFECT_DEPLOYMENT_ID
```

Do not commit credentials or API keys.

## Run the Analysis

Run a task directly:

```bash
cd tasks
python Ingestion.py
python BasicStats.py
python Encoding.py
python Normalization.py
python Binning.py
python ChiSquareTelcoExample.py
python CorrelationCoefficient.py
python PearsonCorrelation.py
python Visualization.py
python FeatureImportanceMLAlgorithms.py
```

## Run the Prefect Flow

Run once:

```bash
cd flows
python -c "from workflow_telco import main_flow; main_flow()"
```

Serve locally on the 120-second schedule:

```bash
cd flows
python workflow_telco.py
```

## Prefect Cloud and API

Configure the environment variables above, then run:

```bash
cd flows
python flowAPI.py
python deploymentAPI.py
python apiTests.py
```

Start the FastAPI service for Swagger UI:

```bash
cd flows
uvicorn main:app --reload
```

Open `http://127.0.0.1:8000/docs`.