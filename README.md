# Medallion Architecture Data Pipeline (Bronze → Silver → Gold)

A production-style batch data pipeline built on **PySpark + Delta Lake**, implementing the
Medallion Architecture pattern used in enterprise data platforms (telecom, banking, retail).

This project is a generalised, public-data version of pipeline patterns I built professionally
at CGI for TalkTalk (UK) and Bell Canada — reconstructed here with an open dataset so the
architecture and code can be shared publicly.

\---

## What this demonstrates

|Capability|Where|
|-|-|
|Metadata-driven ingestion (config-driven, not hardcoded)|`config/pipeline\\\_config.json`, `src/bronze\\\_ingestion.py`|
|Medallion Architecture (Bronze–Silver–Gold) on Delta Lake|`src/bronze\\\_ingestion.py`, `src/silver\\\_transformation.py`, `src/gold\\\_aggregation.py`|
|Schema enforcement, deduplication, ACID writes|`src/silver\\\_transformation.py`|
|Automated data quality validation framework|`src/utils/data\\\_quality.py`|
|Spark performance tuning (partition pruning, broadcast joins, caching)|`src/gold\\\_aggregation.py`|
|Reusable, testable pipeline modules|`src/`, `tests/`|

\---

## Architecture

```
            ┌──────────────┐      ┌──────────────┐      ┌──────────────┐      ┌──────────────┐
 Raw CSV →  │   BRONZE     │  →   │   SILVER     │  →   │    GOLD      │  →   │  BI / Reports │
 (source)   │ Raw ingest + │      │ Cleaned,     │      │ Business     │      │  Power BI /   │
            │ audit cols   │      │ deduped,     │      │ aggregates,  │      │  Notebook     │
            │              │      │ validated    │      │ KPIs         │      │               │
            └──────────────┘      └──────────────┘      └──────────────┘      └──────────────┘
```

* **Bronze** — raw data landed as-is from source, plus ingestion metadata (`\\\_ingested\\\_at`,
`\\\_source\\\_file`, `\\\_batch\\\_id`) for full lineage and replay-ability. No transformation, no data loss.
* **Silver** — schema enforced, deduplicated, validated against the data quality framework,
business rules applied. This is the trusted, queryable layer.
* **Gold** — aggregated, denormalised tables built for direct consumption by BI tools and
reporting, with Spark join/partition tuning applied for performance at scale.

Pipeline behaviour (source tables, load type, primary keys) is **driven entirely by
`config/pipeline\\\_config.json`** rather than hardcoded per-source — this is the same
metadata-driven pattern used to onboard 30+ source tables in production without rewriting
pipeline code per source.

\---

## Tech stack

* **PySpark** — distributed processing
* **Delta Lake** — ACID transactions, schema enforcement, time travel
* **Python 3.10+**
* Designed to run on **Databricks Community Edition** (free) or **local PySpark**

\---

## Dataset

This project uses the **Telco Customer Churn** dataset (public, free) as a stand-in for telecom
usage data:

* Kaggle: search "Telco Customer Churn" (WA\_Fn-UseC\_-Telco-Customer-Churn.csv)
* \~7,000 rows — small enough to run locally, structured enough to show realistic
transformation and validation logic

Download the CSV and place it in `data/raw/telco\\\_customers.csv` before running.

> Swap in any CSV here — the pipeline reads its schema and rules from
> `config/pipeline\\\_config.json`, not from this specific dataset.

\---

## Project structure

```
medallion-architecture-pipeline/
├── README.md
├── requirements.txt
├── .gitignore
├── config/
│   └── pipeline\\\_config.json      # metadata-driven source config
├── data/
│   ├── raw/                      # input CSVs (gitignored)
│   ├── bronze/                   # Delta tables — raw + audit columns
│   ├── silver/                   # Delta tables — cleaned \\\& validated
│   └── gold/                     # Delta tables — business aggregates
├── src/
│   ├── bronze\\\_ingestion.py
│   ├── silver\\\_transformation.py
│   ├── gold\\\_aggregation.py
│   └── utils/
│       └── data\\\_quality.py
├── run\\\_pipeline.py               # orchestrates all three layers
└── tests/
    └── test\\\_data\\\_quality.py
```

\---

## Setup

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\\\\Scripts\\\\activate
pip install -r requirements.txt
```

Download the dataset (see above) into `data/raw/telco\\\_customers.csv`.

## Run

```bash
python run\\\_pipeline.py
```

This runs Bronze → Silver → Gold sequentially and prints a data quality report after the
Silver stage.

\---

## Key engineering decisions

* **Config over code** — adding a new source means adding a JSON entry, not writing a new
ingestion script. Mirrors how 30+ source tables were onboarded in production without
duplicating pipeline logic.
* **Audit columns at Bronze** — every row carries `\\\_ingested\\\_at`, `\\\_source\\\_file`, and
`\\\_batch\\\_id` so any downstream issue can be traced back to the exact load that caused it.
* **Data quality as a library, not inline checks** — validation rules live in
`utils/data\\\_quality.py` so the same checks (null thresholds, duplicate detection, schema
drift, row-count reconciliation) can be reused across every table instead of being
copy-pasted per pipeline.
* **Delta Lake for ACID + schema enforcement** — guards Silver and Gold against silent schema
drift and partial writes, the same guarantee needed for regulated reporting data.

\---

## Results

Results

Pipeline run against the full Telco Customer Churn dataset (7,043 rows).

\*\*Bronze → Silver\*\*

\- 7,043 rows ingested, 7,043 rows written to Silver — \*\*0% row loss\*\*

\- Data quality framework: \*\*9/9 checks passed\*\* (required columns present, null thresholds on all 7 key fields, duplicate primary key check, row-count reconciliation)

\*\*Gold — Churn by Contract Type\*\*

| Contract Type | Total Customers | Churned | Churn Rate | Avg Monthly Charge |
|---|---|---|---|---|
| Month-to-month | 3,875 | 1,655 | 42.71% | $66.40 |
| One year | 1,473 | 166 | 11.27% | $65.05 |
| Two year | 1,695 | 48 | 2.83% | $60.77 |

\*\*Gold — Revenue by Tenure Band\*\*

| Tenure Band | Customer Count | Total Revenue | Avg Monthly Charge |
|---|---|---|---|
| 0–12 months | 2,186 | $601,651.90 | $56.10 |
| 13–36 months | 1,856 | $2,809,133.50 | $63.25 |
| 37–60 months | 1,594 | $5,356,180.85 | $68.53 |
| 60+ months | 1,407 | $7,289,202.45 | $75.95 |

\*\*Insight:\*\* Month-to-month customers churn at more than 15x the rate of two-year contract customers (42.71% vs. 2.83%), while average customer revenue grows steadily with tenure — customers active 60+ months generate over 12x the total revenue of those in their first year. This is the kind of signal the Gold layer is built to surface directly for BI consumption, without further transformation.

## Possible extensions

* Orchestrate with Apache Airflow instead of `run\\\_pipeline.py`
* Add incremental/CDC loading using Delta Lake `MERGE`
* Add a Power BI or simple dashboard reading from the Gold layer
* Add CI (GitHub Actions) running `tests/` on every push

\---

## License

MIT — free to reference, fork, or adapt.

