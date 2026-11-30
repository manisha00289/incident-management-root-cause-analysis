# Incident Management & Root Cause Analysis Platform

**A Python-based incident analytics project featuring application log processing, incident detection, HDFS benchmark log analysis, and experimental machine learning-based anomaly detection. The project aims to evolve into an evidence-driven incident investigation platform.**

![Python](https://img.shields.io/badge/Python-3.14-blue)
![PySpark](https://img.shields.io/badge/PySpark-Local%20Mode-E25A1C)
![Machine Learning](https://img.shields.io/badge/Machine%20Learning-Scikit--learn-orange)
[![Tests](https://github.com/manisha00289/incident-management-root-cause-analysis/actions/workflows/tests.yml/badge.svg)](https://github.com/manisha00289/incident-management-root-cause-analysis/actions/workflows/tests.yml)
![License](https://img.shields.io/badge/License-MIT-green)
![Status](https://img.shields.io/badge/Project-In%20Development-yellow)

## How It Works

```text
  Application logs ──► Parse (regex) ──► Group repeated errors ──► Assign severity ──► JSON report + SQLite
                                         by pipeline + code        (HIGH / MEDIUM / LOW)

  HDFS benchmark logs ──► Parse ──► Match 29 event templates ──► 32 features per block ──► Random Forest
  (11M lines, PySpark)                                             (575K blocks)            anomaly score
```

1. **Parse** raw log lines into structured records (timestamp, level, pipeline or block ID, message).
2. **Detect incidents** by grouping errors that repeat for the same pipeline and error code.
3. **Rank severity** and keep the original log lines as evidence for each incident.
4. **Save** incidents as a JSON report and in a SQLite table for tracking.
5. **Scale up with PySpark**: process the full 11-million-line HDFS benchmark and build 32 count features for each of its 575,061 blocks.
6. **Experiment** with machine learning: score blocks with a Random Forest anomaly detector.

Try it in under a minute: `python scripts/generate_sample_report.py` (see [Sample Output](#sample-output)).

## Project Overview

Modern distributed systems generate millions of log records across applications, databases, servers, and data pipelines. Identifying abnormal behavior and investigating incidents across these logs can be time-consuming and complex.

The **Incident Management & Root Cause Analysis Platform** explores how data engineering, log analytics, machine learning, and incident management can help engineering teams identify and investigate operational issues.

The current implementation consists of two independent Python-based workflows:

- An application log incident detection pipeline with JSON reporting and SQLite persistence.
- An HDFS benchmark log processing pipeline (in Python and in PySpark) with an experimental machine learning anomaly detector.

The long-term goal is to bring these capabilities together into a unified incident investigation platform.

## Problem Statement

Engineering teams often face challenges such as:

- Processing large volumes of application and infrastructure logs.
- Identifying abnormal system behavior.
- Correlating related log events.
- Understanding the evidence behind detected anomalies.
- Tracking incidents and their investigation status.

This project explores how data engineering and machine learning techniques can help address these challenges.

## Architecture

The project currently contains two independently implemented workflows.

```text
             INCIDENT MANAGEMENT PROJECT
                         |
          +--------------+--------------+
          |                             |
          v                             v
  WORKFLOW 1:                    WORKFLOW 2:
  APPLICATION LOGS               HDFS LOG ANALYTICS
          |                             |
          v                             v
  Python Log Parser              HDFS Log Parser
          |                             |
          v                             v
  Error Grouping                 Event Template Matching
          |                             |
          v                             v
  Severity Assignment            Block Feature Aggregation
          |                             |
          v                             v
  JSON + SQLite                  Dataset Preparation
  (Implemented)                        |
                                        v
                                 Random Forest Model
                                 (Experimental)

          FUTURE INTEGRATION
                  |
                  v
       Evidence-Based Investigation
                  |
                  v
          REST API / Dashboard
                  |
                  v
            AWS Deployment
```

The two implemented workflows currently operate independently. Integration into a unified incident investigation platform is part of the development roadmap.

## Technology Stack

| Category | Technologies | Status |
|---|---|---|
| Programming | Python 3.14 | Implemented |
| Data Processing | Python, CSV, NumPy | Implemented |
| Machine Learning | Scikit-learn, Random Forest | Implemented |
| Data Validation | NumPy, CSV-based validation | Implemented |
| Database | SQLite | Implemented |
| Testing | Pytest | Implemented |
| Version Control | Git, GitHub | Implemented |
| Distributed Processing | Apache Spark, PySpark | Implemented (local mode) |
| Cloud Storage | Amazon S3 | Planned |
| Cloud ETL | AWS Glue | Planned |
| Cloud Monitoring | Amazon CloudWatch | Planned |
| Containerization | Docker | Planned |
| CI/CD | GitHub Actions | Implemented |
| API Development | FastAPI | Future Enhancement |
| Dashboard | Streamlit | Future Enhancement |

## Implemented Features

### 1. Incident Detection

- Parses structured application log records.
- Groups repeated errors by pipeline and error code.
- Identifies recurring errors.
- Assigns incident severity.
- Generates incident reports in JSON format.

### 2. SQLite Persistence

- Stores incident information in SQLite.
- Maintains incident identifiers, severity, status, and timestamps.
- Persists supporting evidence.

### 3. HDFS Log Processing

Uses the publicly available HDFS benchmark dataset to explore large-scale log analytics.

Implemented components:

- HDFS log parser.
- Event template matching.
- Block-level event aggregation.
- Event frequency feature extraction.
- Dataset validation and preparation.
- A PySpark version of the full pipeline for the complete 11-million-line dataset (see [PySpark HDFS Processing](#pyspark-hdfs-processing)).

### 4. Machine Learning Anomaly Detection

A Random Forest classifier has been implemented using Scikit-learn to identify anomalous HDFS blocks based on extracted log-event features.

Implemented capabilities:

- 32 numerical features per HDFS block.
- Normal and anomaly label encoding.
- Stratified train/test split preparation.
- Random Forest model training.
- Class-weight balancing to account for class imbalance.
- Model prediction and probability scoring using the trained classifier.

A reproducible evaluation script, `scripts/evaluate_model.py`, runs both the random split and the pattern-separated validation and saves the results to a JSON report.

### 5. Automated Testing

The project currently includes 37 automated tests covering:

- Incident detection.
- HDFS log parsing.
- Event template matching.
- Block feature aggregation.
- Dataset preparation.
- Feature building and model evaluation scripts.

Latest verified result: **37 tests passed.** GitHub Actions runs the full test suite and the sample report on every push to `main`.

## Sample Output

The repository includes a small example log, [`examples/sample_application_log.txt`](examples/sample_application_log.txt), and the report the incident detector produces from it, [`examples/sample_incident_report.json`](examples/sample_incident_report.json).

Regenerate it yourself:

```bash
python scripts/generate_sample_report.py
```

Excerpt from the report:

```json
{
  "lines_parsed": 11,
  "lines_skipped": 1,
  "summary": {
    "total_incidents": 2,
    "high_severity": 1,
    "medium_severity": 1,
    "total_errors": 5,
    "affected_pipelines": 2
  },
  "incidents": [
    {
      "incident_id": "INC-0001",
      "title": "Repeated error: DB_CONN_TIMEOUT",
      "severity": "HIGH",
      "pipeline": "claims_ingest",
      "error_count": 3,
      "first_seen": "2026-11-02 08:02:15",
      "last_seen": "2026-11-02 08:09:02",
      "evidence": [
        { "timestamp": "2026-11-02 08:02:15", "message": "Connection to warehouse timed out after 30s" }
      ]
    }
  ]
}
```

The malformed line in the example log is skipped on purpose, to show how the parser handles bad input.

## Model Evaluation and Validation

The Random Forest classifier was evaluated through exploratory experiments using the HDFS benchmark dataset.

### Initial Random Train/Test Split

An initial stratified 80/20 train/test split produced exceptionally high classification performance:

| Metric | Anomaly Class Result |
|---|---:|
| Precision | 99.59% |
| Recall | 100.00% |
| F1-score | 99.79% |
| ROC-AUC | 1.0000 |
| Average Precision | 0.9993 |

However, further investigation identified substantial overlap in feature patterns between the training and test datasets. Approximately **99.95% of test records contained feature patterns already observed during training.**

This raised concerns about whether the random split adequately measured the model's ability to generalize to previously unseen patterns.

### Pattern-Separated Validation

To investigate generalization, additional five-fold validation experiments were conducted using `StratifiedGroupKFold`, grouping records by their unique numerical feature patterns.

The grouped validation experiments revealed substantial variation in anomaly-class precision across folds:

- Lowest fold precision: approximately 1.06%.
- Highest fold precision: approximately 98.77%.
- Mean fold ROC-AUC: approximately 0.9699.
- Mean fold Average Precision: approximately 0.9604.

The results demonstrate that model performance was sensitive to the distribution of feature patterns and anomaly prevalence across validation folds.

The fold sizes and class distributions also varied considerably because of the distribution of feature-pattern groups.

### Evaluation Conclusion

The initial random split produced excellent metrics, but the pattern-separated experiments revealed important generalization limitations.

The Random Forest classifier remains experimental. Further work is needed on feature engineering, validation strategies, and model evaluation before considering production use.

**Reproducibility note:** The figures above come from exploratory experiments during development. Run `scripts/evaluate_model.py` (see [Reproducing the Model Evaluation](#reproducing-the-model-evaluation)) to regenerate both evaluations from scratch. It saves every metric, fold by fold, to `reports/model_evaluation.json`.

## HDFS Benchmark Dataset

This project uses the HDFS benchmark dataset from [LogHub](https://github.com/logpai/loghub).

The benchmark contains distributed-system logs generated in a private cloud environment and labeled for normal and anomalous behavior.

Dataset characteristics used in the current experiment:

| Metric | Value |
|---|---:|
| Log records | 11,175,629 |
| HDFS blocks | 575,061 |
| Event templates | 29 |
| Normal blocks | 558,223 |
| Anomalous blocks | 16,838 |

### Dataset Files

The following source files are required for the current HDFS processing workflow:

- `HDFS.log` – Raw HDFS system log records.
- `HDFS.log_templates.csv` – Event templates used for log event matching.
- `anomaly_label.csv` – Ground-truth normal and anomaly labels.

The block-level feature file (`block_features.csv`) is generated during processing and is not included in the repository.

The original dataset is not bundled with this project. Download and prepare it separately from LogHub. See [Reproducing the Model Evaluation](#reproducing-the-model-evaluation) for the two commands that build features and evaluate the model.

The raw dataset and generated feature files are maintained outside this GitHub repository.

## PySpark HDFS Processing

`backend/spark_hdfs_processor.py` processes the full HDFS benchmark with PySpark DataFrames, running locally on all CPU cores:

1. Parses about 11 million raw log lines with native Spark regular expressions.
2. Matches each message against the 29 LogHub event templates.
3. Cross-checks a sample of Spark matches against the Python event matcher (latest run: 1,000 records, 0 mismatches).
4. Aggregates one feature row per HDFS block (575,061 blocks) and writes them to CSV in the same format as the Python pipeline, so `scripts/evaluate_model.py` can use the output directly.

```bash
python -m backend.spark_hdfs_processor --log-file data/raw/HDFS.log --templates data/raw/HDFS.log_templates.csv --output data/processed/spark_block_features.csv
```

Requires Java 17 or later. On Windows, Spark may warn about a missing `winutils.exe`; this does not affect the run.

## Reproducing the Model Evaluation

1. Download `HDFS.log`, `HDFS.log_templates.csv`, and `anomaly_label.csv` from [LogHub](https://github.com/logpai/loghub) into `data/raw/`.

2. Build the block-level features with either the Python script below or the [PySpark processor](#pyspark-hdfs-processing). Both produce the same CSV columns. This step reads about 11 million log lines, so it takes a while:

   ```bash
   python scripts/build_hdfs_features.py --log-file data/raw/HDFS.log --templates data/raw/HDFS.log_templates.csv --output data/processed/block_features.csv
   ```

3. Run both evaluations, the random 80/20 split and the pattern-separated 5-fold validation:

   ```bash
   python scripts/evaluate_model.py --features data/processed/block_features.csv --labels data/raw/anomaly_label.csv --output reports/model_evaluation.json
   ```

The report records the Python, scikit-learn, and NumPy versions and the random seed, so results can be compared across runs.

## Project Structure

```text
incident-management-root-cause-analysis/
│
├── backend/
│   ├── __init__.py
│   ├── main.py
│   ├── database.py
│   ├── hdfs_parser.py
│   ├── event_matcher.py
│   ├── block_processor.py
│   ├── dataset_preparation.py
│   ├── anomaly_detector.py
│   ├── spark_hdfs_processor.py
│   └── spark_smoke_test.py
│
├── scripts/
│   ├── generate_sample_report.py
│   ├── build_hdfs_features.py
│   └── evaluate_model.py
│
├── examples/
│   ├── sample_application_log.txt
│   └── sample_incident_report.json
│
├── tests/
│   ├── test_incidents.py
│   ├── test_hdfs_parser.py
│   ├── test_event_matcher.py
│   ├── test_block_processor.py
│   ├── test_dataset_preparation.py
│   └── test_evaluation_scripts.py
│
├── .github/
│   └── workflows/
│       └── tests.yml
│
├── requirements.txt
├── pytest.ini
├── .gitignore
├── LICENSE
└── README.md
```

Local runtime data, downloaded datasets, and generated processing outputs are excluded from Git.

## Getting Started

### Prerequisites

- Python 3.14 or a compatible Python environment.
- Java 17 or later (only for the PySpark processor).
- Git.
- GitHub repository cloned locally.

### 1. Clone the repository

```bash
git clone https://github.com/manisha00289/incident-management-root-cause-analysis.git

cd incident-management-root-cause-analysis
```

### 2. Create a virtual environment

Windows PowerShell:

```powershell
python -m venv .venv
```

### 3. Install dependencies

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

### 4. Run automated tests

```powershell
.\.venv\Scripts\python.exe -m pytest -v
```

### 5. Generate the sample incident report

```powershell
.\.venv\Scripts\python.exe scripts\generate_sample_report.py
```

**Note:** These steps run the tests and the sample report. To run the full HDFS processing and model evaluation, download the dataset and follow [Reproducing the Model Evaluation](#reproducing-the-model-evaluation).

## Development Roadmap

The project is being developed incrementally across four phases.

### Phase 1: Core Processing and Detection

- [x] Initial incident detection pipeline.
- [x] SQLite incident persistence.
- [x] HDFS log parser.
- [x] Event template matcher.
- [x] Block-level feature aggregation.
- [x] Dataset preparation.
- [x] Initial Random Forest anomaly detector.
- [x] Automated unit tests.
- [x] Reproducible feature build and model evaluation scripts.
- [x] Sample incident report.

### Phase 2: Investigation Intelligence

- [ ] Evidence-based root cause investigation engine.
- [ ] Incident correlation and enrichment.
- [ ] Evidence generation and investigation recommendations.

### Phase 3: Application Development

- [ ] REST API development.
- [ ] Interactive incident management dashboard.
- [ ] End-to-end integration testing.

### Phase 4: Cloud and Distributed Engineering

- [x] PySpark-based HDFS processing (local mode).
- [ ] AWS cloud integration.
- [ ] Docker-based deployment.
- [x] CI/CD automation using GitHub Actions (tests run on every push).
- [ ] Cloud monitoring with Amazon CloudWatch.

## Engineering Approach

The project follows an incremental engineering approach:

1. Build modular and reusable components.
2. Validate data quality before model training.
3. Use automated tests to protect existing functionality.
4. Evaluate machine learning models using appropriate validation strategies.
5. Develop evidence-based investigation capabilities.
6. Progress toward a cloud-deployable application.

## Research References

- Wei Xu, Ling Huang, Armando Fox, David Patterson, and Michael Jordan. *Detecting Large-Scale System Problems by Mining Console Logs*. SOSP 2009.
- Jieming Zhu, Shilin He, Pinjia He, Jinyang Liu, and Michael R. Lyu. *Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics*. ISSRE 2023.

## License

This project is licensed under the MIT License. See [LICENSE](LICENSE) for details.

---

**Project Status:** Active Development

Built to explore the intersection of Data Engineering, Machine Learning, and Software Engineering for intelligent incident investigation.
