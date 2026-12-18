# Banking Fraud Detection Pipeline

A portfolio data engineering project that ingests banking transactions,
cleans them with data quality checks, flags suspicious transactions with
explainable rules, and publishes Gold KPI tables for fraud review and
dashboard reporting.

Author: Dharma Cheemakurthi
GitHub: https://github.com/Deepak261220

## Architecture

This project follows a Bronze-Silver-Gold lakehouse design on Azure:

1. Ingestion - Azure Data Factory (ADF) copies raw transaction files from
   the source system into the Bronze container in Azure Data Lake Storage
   Gen2 (ADLS Gen2), keeping the raw files unchanged for audit and replay.
2. Bronze - raw landing zone in ADLS Gen2
   (`abfss://bronze@<storage-account>.dfs.core.windows.net/banking/transactions/`).
3. Silver - Azure Databricks PySpark notebook
   `notebooks/01_bronze_to_silver.py` reads Bronze, applies cleaning and
   data quality checks (dedupe on transaction_id, null checks on required
   fields, type casting, positive amount check, known channel check),
   adds fraud rule flags and a risk score, and writes a curated Silver
   Delta table partitioned by transaction month
   (`abfss://silver@<storage-account>.dfs.core.windows.net/banking/transactions/`).
4. Gold - Databricks PySpark notebook `notebooks/02_silver_to_gold.py`
   builds Gold KPI Delta tables in the Gold container
   (`abfss://gold@<storage-account>.dfs.core.windows.net/banking/`):
   kpi_summary, fraud_by_channel, fraud_by_merchant_category,
   fraud_by_state, fraud_by_month, and flagged_transactions.
5. Reporting - Power BI connects to the Gold Delta tables for KPI cards,
   channel and category breakdowns, and the analyst review queue. A local
   stand-in for that report is `dashboard.html` in this repo, built from
   the same Gold numbers with no external dependencies.

The notebooks and SQL describe the Azure design. The local runner
`src/run_pipeline.py` implements the same Bronze-Silver-Gold logic in pure
Python so the pipeline can be run and verified anywhere without Azure.

## Data source

Synthetic sample data - not real banking data. The file
`data/sample/banking_transactions.csv` contains 200 generated
transactions for portfolio demonstration only. No real customers, accounts,
or card numbers are included, and the fraud label is synthetic.

## Schema

| Column | Type | Description |
| --- | --- | --- |
| transaction_id | string | Unique transaction identifier, dedupe key |
| customer_id | string | Synthetic customer identifier |
| transaction_date | date | Transaction date, format YYYY-MM-DD |
| channel | string | atm, card_present, mobile, or online |
| amount | decimal | Transaction amount in USD |
| merchant_category | string | dining, electronics, fuel, grocery, retail, travel, or utilities |
| state | string | US state code |
| is_fraud | integer | Synthetic fraud label, 1 for fraud and 0 otherwise |

Silver adds: transaction_month, fraud_flags, flag_count, risk_score, and
is_rule_flagged.

## Fraud rules

Rule flags are separate from the labeled is_fraud field. A transaction is
flagged for analyst review when any rule matches:

- high_amount_500_plus - amount is $500 or more (risk score +50)
- remote_high_amount_300_plus - amount is $300 or more on the online or
  mobile channel (risk score +30)
- high_risk_category_400_plus - amount is $400 or more in the electronics
  or travel category (risk score +20)

Risk score is capped at 100. The flagged_transactions Gold table is the
analyst review queue, sorted by risk score and amount.

## KPIs

- Total transactions and unique customers
- Total, average, minimum, and maximum transaction amount
- Labeled fraud count, rate, and amount
- Rule-flagged count, rate, and amount
- Breakdowns by channel, merchant category, state, and month

SQL versions of these KPIs are in `sql/gold_kpis.sql`.

## How to run locally

Requires Python 3. No third-party packages are needed.

```bash
cd banking-fraud-detection-pipeline
python3 src/run_pipeline.py
```

Optional arguments:

```bash
python3 src/run_pipeline.py --input data/sample/banking_transactions.csv --output-dir output
```

Outputs written to `output/`:

- `kpi_summary.json` - KPI summary plus channel, category, state, and month breakdowns
- `silver_transactions.csv` - cleaned Silver rows with fraud flags
- `flagged_transactions.csv` - analyst review queue
- `gold_by_channel.csv`, `gold_by_merchant_category.csv`,
  `gold_by_state.csv`, `gold_by_month.csv` - Gold aggregations

Open `dashboard.html` in a browser to see the KPI cards and charts.

To run the Azure design instead, replace the storage account name in the
notebooks, land the sample CSV in the Bronze container with ADF, then run
`notebooks/01_bronze_to_silver.py` followed by
`notebooks/02_silver_to_gold.py` in Databricks.

## Verified results

Numbers below are from an actual local run of `python3 src/run_pipeline.py`
on the synthetic sample data in this repo.

- Bronze rows: 200
- Silver rows: 200 (dropped by data quality checks: 0)
- Total transactions: 200
- Unique customers: 73
- Date range: 2025-01-01 to 2025-12-31
- Total amount: $21,469.12
- Average amount: $107.35
- Minimum amount: $2.98
- Maximum amount: $971.71
- Labeled fraud: 1 transactions (0.50%), $183.53
- Rule-flagged for review: 11 transactions (5.50%), $6,335.97

### By channel

| Channel | Transactions | Total amount | Avg amount | Labeled fraud | Rule-flagged |
| --- | ---: | ---: | ---: | ---: | ---: |
| atm | 54 | $5,410.09 | $100.19 | 0 | 2 |
| card_present | 62 | $6,000.77 | $96.79 | 0 | 1 |
| mobile | 46 | $6,266.16 | $136.22 | 1 | 6 |
| online | 38 | $3,792.10 | $99.79 | 0 | 2 |

### By merchant category

| Merchant category | Transactions | Total amount | Avg amount | Rule-flagged |
| --- | ---: | ---: | ---: | ---: |
| electronics | 35 | $4,513.10 | $128.95 | 2 |
| dining | 38 | $3,971.49 | $104.51 | 2 |
| retail | 23 | $3,441.82 | $149.64 | 2 |
| travel | 28 | $3,091.48 | $110.41 | 3 |
| fuel | 24 | $2,616.05 | $109.00 | 2 |
| grocery | 27 | $2,372.78 | $87.88 | 0 |
| utilities | 25 | $1,462.40 | $58.50 | 0 |

Note: the labeled fraud rate is very low in this small synthetic sample,
so the rule-flagged review queue is the main fraud detection output. The
rules are a transparent baseline that a production system would tune with
analyst feedback and, where labeled data allows, a machine learning model.

## Project structure

```text
banking-fraud-detection-pipeline/
  README.md
  dashboard.html
  data/sample/banking_transactions.csv
  notebooks/01_bronze_to_silver.py
  notebooks/02_silver_to_gold.py
  output/                  (generated by the local run)
  sql/gold_kpis.sql
  src/run_pipeline.py
```

## Skills demonstrated

Azure Data Factory ingestion design, ADLS Gen2 Bronze-Silver-Gold layout,
Databricks PySpark, Delta Lake tables, data quality checks, explainable
fraud rules, SQL KPI queries, Power BI reporting design, and a tested
local Python pipeline.
