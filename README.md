# Module 4 - Prefect Telco Churn DataOps Pipeline

An API-driven, cloud-native data pipeline that takes the Kaggle **Telco
Customer Churn** dataset from raw CSV through ingestion, pre-processing,
exploratory analysis and feature-importance modelling - orchestrated end to
end with [Prefect](https://www.prefect.io/) and scheduled every 2 minutes.

This project is the solution to *AIMLCZG549 - API-driven Cloud Native
Solutions, Assignment I*. It combines two stages of a DataOps lab:

- **Standalone analysis scripts** (`tasks/`) - runnable one at a time, by hand
- **Prefect orchestration** (`flows/`) - wraps those scripts as tasks in a
  scheduled, cloud-deployable flow

---

## Project Structure
```
04_dataops_pipeline/
├── flows/
│   ├── workflow_telco.py       # Main Prefect flow: orchestrates all 10 tasks
│   ├── deploymentAPI.py        # Fetches deployment info via Prefect Cloud REST API
│   ├── flowAPI.py              # Fetches flow info + recent runs via Prefect Cloud REST API
│   ├── apiTests.py             # API testing: verifies HTTP status codes (200/404/422/401)
│   └── config.py               # Env-driven Prefect Cloud credentials
├── tasks/
│   ├── common.py                        # Shared loader (TotalCharges fix + median imputation)
│   ├── Ingestion.py                     # 1.2 Load + validate the Kaggle dataset
│   ├── BasicStats.py                    # 1.3 Summary stats, dtypes, missing values, imputation
│   ├── Encoding.py                      # One-hot / binary / label encoding
│   ├── Normalization.py                 # Min-Max normalization of numeric columns
│   ├── Binning.py                       # Distance + frequency binning of tenure
│   ├── ChiSquareTelcoExample.py         # Chi-square: Contract vs Churn (+ all categoricals)
│   ├── CorrelationCoefficient.py        # Correlation matrix + heatmap
│   ├── PearsonCorrelation.py            # Pearson r: tenure vs TotalCharges (+ vs Churn)
│   ├── Visualization.py                 # Univariate + bivariate plots
│   └── FeatureImportanceMLAlgorithms.py # Decision Tree + Random Forest importances
├── data/
│   └── Telco_data.csv          # Kaggle Telco Customer Churn (7,043 rows)
├── output/                     # Generated plots land here (gitignored)
├── docs/
│   ├── postman_collection.json # Postman requests with status-code assertions
│   └── api_samples/            # Request/response JSON saved by apiTests.py
├── prefect.yaml                # Declarative deployment config (no secrets)
├── .prefectignore              # Files excluded from deployment packaging
├── requirements.txt
├── .env.example                # Template for required environment variables
└── .gitignore
```

Each task script is fully runnable on its own (`python tasks/BasicStats.py`)
**or** as a step inside the orchestrated flow. This dual-mode design keeps
the analysis scripts useful for ad hoc, interactive data science while also
letting them plug into a production pipeline.

---

## Dataset
**Telco Customer Churn** - IBM sample data published on Kaggle:
<https://www.kaggle.com/datasets/blastchar/telco-customer-churn>

7,043 customers x 21 columns:
`customerID, gender, SeniorCitizen, Partner, Dependents, tenure, PhoneService,
MultipleLines, InternetService, OnlineSecurity, OnlineBackup, DeviceProtection,
TechSupport, StreamingTV, StreamingMovies, Contract, PaperlessBilling,
PaymentMethod, MonthlyCharges, TotalCharges, Churn`.

**Business problem:** a telecom operator loses revenue when customers churn.
The pipeline identifies which customer attributes are associated with churn so
that retention offers can be targeted.

The file is stored as `data/Telco_data.csv`. To re-download the original from
Kaggle, use the Kaggle website or CLI
(`kaggle datasets download -d blastchar/telco-customer-churn`) and save the CSV
under that name. Data quirk: `TotalCharges` has 11 blank values (customers with
tenure 0) - handled in `BasicStats.py` / `common.py`.

---

## Setup
```bash
cd 04_dataops_pipeline

# 1. Install dependencies
pip install -r requirements.txt

# 2. Log in to Prefect Cloud (free account at https://app.prefect.cloud)
prefect cloud login

# 3. Configure Prefect Cloud credentials (needed for deploymentAPI.py /
#    flowAPI.py / apiTests.py)
cp .env.example .env
# then edit .env with your real PREFECT_API_KEY, account ID, workspace ID,
# and (after the first deployment appears) the deployment and flow IDs
```

**Never commit your `.env` file.** It's already listed in `.gitignore`.

---

## Running the Pipeline

### Option A - Run a single task script directly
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

### Option B - Run the full flow once, locally
```bash
cd flows
python -c "from workflow_telco import main_flow; main_flow()"
```

### Option C - Serve the flow as a long-running, scheduled process
```bash
cd flows
python workflow_telco.py
# Runs the flow every 2 minutes (interval=120); visible in the Prefect Cloud dashboard
```

### Option D - Deploy declaratively to Prefect Cloud
```bash
prefect cloud login -k $PREFECT_API_KEY
prefect deploy
```
This uses `prefect.yaml`, which defines the entrypoint, the 120-second
schedule, and the work pool without embedding any secrets in the file itself.
(Replace the placeholder `git_clone` repository URL with your own repo.)

### Prefect Cloud API access (Sub-Objective 2)
Find your account and workspace IDs in the Prefect Cloud URL
(`app.prefect.cloud/account/<ACCOUNT_ID>/workspace/<WORKSPACE_ID>/...`), create
an API key under *Profile -> API Keys*, then copy the deployment and flow IDs
from their pages in the dashboard into `.env`.
```bash
cd flows
python flowAPI.py          # flow details + recent runs
python deploymentAPI.py    # deployment details (schedule, status, tags, ...)
python apiTests.py         # status-code tests -> table + docs/api_samples/*.json
```
For screenshots, import `docs/postman_collection.json` into Postman (or
Thunder Client), set the collection variables and run it.

---

## Pipeline Flow
```
Ingestion -> BasicStats -> Encoding -> Normalization -> Binning -> ChiSquare
    -> Correlation -> PearsonCorrelation -> Visualization
    -> FeatureImportance (Decision Tree + Random Forest)
```
Each task is independent and logs its own output via Python's `logging`
module, so when run inside Prefect, everything is visible in the Prefect UI
as structured task logs (not just raw `print()` output).

### Actual results on the bundled dataset
- **Missing values:** 11 in `TotalCharges` before, 0 after median imputation (1397.475)
- **Chi-square (Contract vs Churn):** chi2 = 1184.6, p ~ 5.9e-258 -> associated
  (reject H0 at alpha=0.05); Cramer's V = 0.41, the strongest of all categoricals
- **Pearson (tenure vs TotalCharges):** r ~ 0.826 -> strong positive correlation
- **Pearson (tenure vs Churn):** r ~ -0.352 -> weak-to-moderate negative
- **Churn by tenure bin (equal-width):** 46.4% -> 26.2% -> 21.7% -> 15.0% -> 7.3%
- **Model accuracy:** Decision Tree 0.784, Random Forest 0.805
- **Feature importance:** `Contract` leads the Decision Tree; `tenure` and
  `Contract` lead the Random Forest; `gender` and `PhoneService` contribute least

---

## Mapping to the Assignment

| Assignment activity | Where it is implemented |
|---|---|
| 1.1 Business understanding | This README (Dataset section) and the report |
| 1.2 Data ingestion (public Kaggle dataset, sufficient records) | `data/Telco_data.csv`, `tasks/Ingestion.py` |
| 1.3 Pre-processing: summary stats, missing values, imputation, dtypes, normalization | `tasks/BasicStats.py`, `tasks/Normalization.py` |
| 1.4 EDA: correlation, categorical association, binning, encoding, feature importance, charts | `CorrelationCoefficient.py`, `PearsonCorrelation.py`, `ChiSquareTelcoExample.py`, `Binning.py`, `Encoding.py`, `FeatureImportanceMLAlgorithms.py`, `Visualization.py` |
| 1.5 DataOps: workflow every 2 minutes, logs, Cloud dashboard | `flows/workflow_telco.py` (`interval=120`), `prefect.yaml`, Prefect Cloud |
| 3.1 Retrieve application details via built-in APIs | `flows/flowAPI.py`, `flows/deploymentAPI.py` |
| 3.2 Display at least four details | Both scripts log 5+ details each (name, id, status, tags, schedule, entrypoint, runs, ...) |
| 3.3 API testing + documentation | `flows/apiTests.py`, `docs/postman_collection.json`, `docs/api_samples/` |

---

## Notes on Security
- `.gitignore` excludes `.env` and any file matching `*API_Key*.txt`.
- `.prefectignore` excludes the raw dataset and generated plots from
  deployment packages - only code gets shipped.
- If a real Prefect Cloud API key was ever committed to source control,
  **revoke and rotate it** in the Prefect Cloud UI before continuing to
  use this project against a real workspace.

---

## Suggested video outline (5-8 min)
1. Problem, dataset (Kaggle link) and project structure.
2. Run `python Ingestion.py` and `python BasicStats.py`; show the missing-value imputation log.
3. Run `python workflow_telco.py`; show the deployment with an every-2-minutes schedule in Prefect Cloud.
4. Open 2-3 flow runs: task graph and per-task logs; show `output/` charts.
5. Run `flowAPI.py`, `deploymentAPI.py`, `apiTests.py`; show the 200/404/422 results.
6. Show Postman requests and status codes.
7. Each member states their contribution.
