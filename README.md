# E-commerce Data Lakehouse

An end-to-end data engineering project that ingests e-commerce data from a REST API, processes it through Bronze/Silver/Gold layers, loads it into Snowflake, and adds an AI layer that lets you query your data in simple & plain English.

---

## Why I Built This

I wanted to build something that goes beyond basic ETL tutorials. Most projects just move data from A to B. This one includes a full medallion architecture on AWS, dbt transformations in Snowflake, and an AI layer built with a locally running LLM. Important thing is that no paid API keys needed.

---

## Project Architecture

```
FakeStore API + Faker (synthetic data)
        ↓
Python Ingestion → AWS S3 (raw JSON)
        ↓
AWS Glue PySpark → Bronze / Silver / Gold (Parquet)
        ↓
AWS Glue Crawler + Athena (cataloging + SQL on S3)
        ↓
Snowflake (serving layer via dbt)
        ↓
AI Layer - NL to SQL (Ollama + LangChain)
AI Layer — Anomaly Detection (scikit-learn)
```

---

## Tech Stack Used

| Layer | Tool |
|-------|------|
| Data Source | FakeStore API, Faker |
| Storage | AWS S3 |
| Processing | AWS Glue, PySpark |
| Cataloging | AWS Glue Crawler, Athena |
| Transformation | dbt Core |
| Warehouse | Snowflake |
| Orchestration | AWS Glue Workflows |
| AI / NL to SQL | Ollama, LangChain, qwen2.5-coder |
| Anomaly Detection | scikit-learn (Isolation Forest) |
| CI/CD | GitHub Actions |
| Language | Python, SQL |

---

## What the Pipeline Does

**Ingestion**
Pulls products, users, and orders from the FakeStore API. Uses Faker to generate 500 synthetic orders with realistic data for example: dates, quantities, shipping addresses.

**Bronze Layer**
Reads raw JSON from S3 and writes it as Parquet with metadata columns (ingestion timestamp, source, layer). No transformations yet. It is just a reliable raw data storage.

**Silver Layer**
Cleans and standardizes the data. Handles nulls, deduplicates records, fixes data types, extracts nested fields (name, address), and adds date partitioning columns.

**Gold Layer**
Builds three business-ready datasets:
- Daily revenue aggregates
- Customer RFM segmentation (Recency, Frequency, Monetary)
- Product performance with rankings

**dbt + Snowflake**
Loads Gold data into Snowflake RAW schema. dbt builds staging views and mart tables with tests for data quality — not_null, unique, accepted_values.

**NL to SQL**
A locally running LLM (qwen2.5-coder via Ollama) takes plain English questions and generates SQL against your Snowflake marts. No OpenAI API needed it runs entirely on your machine.

## Demo

<img src="screenshots/NL_to_SQL_Demo.png" width="400"/>

---

**Anomaly Detection**
Isolation Forest model trained on 5 revenue metrics. Flags days where revenue, order volume, or customer behaviour looks unusual. Also saves a chart showing normal vs anomalous days.

## Detection Output

<img src="screenshots/Anomaly_Detection_Output.png" width="500"/>

## Anomaly Chart

<img src="ai_layer/anomaly_report.png" width="500"/>

---

## Project Structure

```
ecom-lakehouse/
├── ingestion/
│   ├── api_ingestion.py        # pulls data from API → S3
│   ├── create_s3_structure.py  # sets up S3 folders
│   └── load_to_snowflake.py    # loads Gold data → Snowflake
├── glue_jobs/
│   ├── bronze_pipeline.py      # raw JSON → Parquet
│   ├── silver_pipeline.py      # cleaning + standardization
│   ├── gold_pipeline.py        # business metrics
│   └── upload_scripts.py       # uploads scripts to S3
├── dbt_project/
│   ├── models/
│   │   ├── staging/            # views on top of RAW tables
│   │   └── marts/              # final business tables
│   └── macros/                 # custom schema macro
├── ai_layer/
│   ├── nl_to_sql.py            # natural language → SQL
│   └── anomaly_detection.py    # ML anomaly detection
└── .github/
    └── workflows/              # CI/CD pipeline
```

---

## How to Run It

### Prerequisites
- Python 3.12
- AWS account (free tier)
- Snowflake account (free trial)
- Ollama installed locally

### Setup

```bash
git clone https://github.com/yourusername/ecom-lakehouse.git
cd ecom-lakehouse
python3.12 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Create a `.env` file:
```
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
AWS_REGION=eu-central-1
S3_BUCKET_NAME=ecom-lakehouse-raw
SNOWFLAKE_USER=your_user
SNOWFLAKE_PASSWORD=your_password
SNOWFLAKE_ACCOUNT=your_account
SNOWFLAKE_DATABASE=ECOM_LAKEHOUSE
SNOWFLAKE_WAREHOUSE=ECOM_WH
SNOWFLAKE_ROLE=ACCOUNTADMIN
```

### Run the Pipeline

```bash
# Step 1 — Ingest data to S3
python ingestion/api_ingestion.py

# Step 2 — Run Glue jobs (Bronze → Silver → Gold)
# Trigger from AWS Glue console or CLI

# Step 3 — Load to Snowflake
python ingestion/load_to_snowflake.py

# Step 4 — Run dbt transformations
cd dbt_project
dbt run
dbt test

# Step 5 — Ask questions in plain English
python ai_layer/nl_to_sql.py

# Step 6 — Detect anomalies
python ai_layer/anomaly_detection.py
```

---

## dbt Models

| Model | Schema | Type | Description |
|-------|--------|------|-------------|
| stg_revenue | STAGING | View | Cleaned revenue data |
| stg_customers | STAGING | View | Cleaned customer data |
| stg_products | STAGING | View | Cleaned product data |
| fct_daily_revenue | MARTS | Table | Daily revenue metrics |
| dim_customers | MARTS | Table | RFM customer segments |
| fct_product_performance | MARTS | Table | Product rankings |

---

## Sample Outputs

**Customer Segmentation**
```
Champions       → 23 customers, avg spend $12,400
Loyal Customers → 31 customers, avg spend $6,800
At Risk         → 18 customers, avg spend $2,100
```

**Anomaly Detection**
```
Total days analyzed: 91
Anomalous days:      9  (9.9%)
Min daily revenue:   $29.55   ← flagged
Max daily revenue:   $18,199  ← flagged
```

## Connect

- LinkedIn: https://www.linkedin.com/in/vamsi-bandaru-688473216/
- GitHub: https://github.com/itspsv