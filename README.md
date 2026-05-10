# ETL Pipeline with Airflow, Spark, S3, MongoDB and Amazon Redshift

An end-to-end ETL (Extract, Transform, Load) data pipeline that processes Romanian COVID-19 county data. Raw JSON is pulled from an AWS S3 Data Lake, transformed with PySpark to calculate day-over-day differences per county, and loaded into either MongoDB or Amazon Redshift — all orchestrated automatically by Apache Airflow running inside Docker.

---

## Table of Contents

- [Architecture](#architecture)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Setup & Configuration](#setup--configuration)
- [Installation](#installation)
- [Running the Pipeline](#running-the-pipeline)
- [Pipeline Tasks](#pipeline-tasks)
- [Spark Transformation Logic](#spark-transformation-logic)
- [Switching Between MongoDB and Redshift](#switching-between-mongodb-and-redshift)
- [Shutting Down](#shutting-down)

---

## Architecture

```
AWS S3 (countyData.json)
        │
        ▼
  parseJsonFile          ← Extract: download & parse JSON → parsedData.csv
        │
        ▼
  processParsedData      ← Transform: PySpark day-over-day diff → results.csv
        │
        ▼
    saveToDB             ← Load: MongoDB (upsert) OR Redshift (COPY via S3)
```

The full pipeline is a DAG managed by Apache Airflow and scheduled to run daily.

---

## Tech Stack

| Tool | Role |
|---|---|
| **Apache Airflow 2.0.1** | Pipeline orchestration & scheduling |
| **PySpark** | Distributed data transformation |
| **AWS S3** | Data Lake (source JSON + results staging) |
| **MongoDB** | NoSQL output database (optional) |
| **Amazon Redshift** | Data Warehouse output (default) |
| **PostgreSQL 13** | Airflow internal metadata store |
| **Docker / Docker Compose** | Container runtime |
| **Python 3** | Application language |

---

## Project Structure

```
ETL-pipeline/
├── dags/
│   └── dagRun.py             # Airflow DAG — all pipeline tasks
├── sparkFiles/
│   └── sparkProcess.py       # PySpark transformation script
├── airflow-data/
│   ├── airflow.cfg           # Airflow configuration
│   └── creds/
│       └── s3                # AWS credentials for S3 access
├── Dockerfile                # Extends Airflow image with Java + pip packages
├── docker-compose.yml        # Defines all services
├── requirements.txt          # Python dependencies
└── README.md
```

---

## Prerequisites

Before you begin, make sure you have the following:

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/)
- An [AWS S3 bucket](https://docs.aws.amazon.com/AmazonS3/latest/userguide/create-bucket-overview.html) containing your source JSON file
- An AWS IAM user with S3 read/write access, and its access key + secret
- Either a [MongoDB database](https://www.mongodb.com/basics/create-database) or an [Amazon Redshift cluster](https://docs.aws.amazon.com/redshift/latest/gsg/getting-started.html) as your target store

---

## Setup & Configuration

### 1. AWS S3 credentials

Fill in your AWS credentials in `airflow-data/creds/s3`:

```ini
[airflow-spark1]
aws_access_key_id = YOUR_ACCESS_KEY
aws_secret_access_key = YOUR_SECRET_KEY
```

### 2. S3 bucket and file name

In `dags/dagRun.py`, update the S3 bucket name and file key (lines ~148–150):

```python
key = 'countyData.json'       # filename in your S3 bucket
bucket = 'your-bucket-name'   # your S3 bucket name
```

### 3. Choose your target database

At the top of `dags/dagRun.py` (lines 17–18), select the target:

```python
# database = 'mongoDB'
database = 'Redshift'   # ← active
```

**If using MongoDB**, provide your connection string (line ~22):

```python
client = pymongo.MongoClient('your_mongodb_connection_string')
```

**If using Redshift**, fill in your cluster details (lines ~29–34):

```python
dbname   = 'your_db_name'
host     = 'your-cluster.region.redshift.amazonaws.com'
port     = '5439'
user     = 'your_user'
password = 'your_password'
awsIAMrole = 'arn:aws:iam::ACCOUNT_ID:role/ROLE_NAME'
```

### 4. Create the `.env` file

In the project root, run:

```bash
echo -e "AIRFLOW_UID=$(id -u)\nAIRFLOW_GID=0" > .env
```

---

## Installation

Build and start all containers:

```bash
docker-compose up -d
```

This will pull images and start: `airflow-webserver`, `airflow-scheduler`, `postgres`, and `airflow-init`.

Check that all containers are healthy (may take up to 30 seconds):

```bash
docker ps
```

All containers should show the `healthy` status.

---

## Running the Pipeline

1. Open the Airflow UI at [http://localhost:8080](http://localhost:8080)
   - Default credentials: **airflow / airflow**

2. Find the DAG named `analyze_json_data` in the DAGs list.

3. Toggle it **on** (unpause) and trigger it manually, or wait for the daily schedule.

4. Click the DAG name → **Graph View** to watch each task execute in real time.

---

## Pipeline Tasks

| Task | Type | Description |
|---|---|---|
| `getLastProcessedDate` | PythonOperator | Queries the DB for the most recent stored date; pushes it to XCom |
| `getDate` | BranchPythonOperator | Routes to `parseJsonFile` if data is available, or `endRun` if not |
| `parseJsonFile` | BranchPythonOperator | Downloads JSON from S3, extracts county totals, saves `parsedData.csv` |
| `processParsedData` | BashOperator | Runs `sparkProcess.py` to calculate daily diffs, saves `results.csv` |
| `saveToDB` | PythonOperator | Loads `results.csv` into MongoDB (upsert) or Redshift (COPY from S3) |
| `endRun` | DummyOperator | Terminal task; all branches converge here |

**XCom**: The `fetchedDate` value is passed between tasks using Airflow's XCom system, ensuring only new data is processed on each run.

---

## Spark Transformation Logic

`sparkFiles/sparkProcess.py` reads `parsedData.csv` and calculates the **day-over-day new cases** per county:

1. Loads the CSV into a Spark DataFrame with schema inference.
2. Converts the `dateFor` column from string to date type.
3. Applies a **Window function** ordered by date descending, using `lead()` to align each day's total with the previous day's total in the same row.
4. For each county column, calculates `today − yesterday`. Any negative result (caused by data recording errors) is clamped to `0`.
5. Saves the result DataFrame as `results.csv`.

**Example:**

| dateFor | AB (total) | → | AB (daily diff) |
|---|---|---|---|
| 2021-04-08 | 19150 | → | 104 |
| 2021-04-07 | 19046 | → | ... |

---

## Switching Between MongoDB and Redshift

Edit the single line at the top of `dags/dagRun.py`:

```python
database = 'mongoDB'    # use MongoDB
# database = 'Redshift' # use Redshift
```

No other code changes are needed — the `saveToDB` task handles both paths internally.

**MongoDB** stores each row as a document in the `countyDiff` collection and uses `upsert` so re-runs are idempotent.

**Redshift** uploads `results.csv` to S3 first, then uses the `COPY` command to bulk-load into the `counties` table — the most efficient loading method for Redshift.

---

## Shutting Down

Stop and remove all containers:

```bash
docker-compose down
```

To rebuild after changing `docker-compose.yml`, `Dockerfile`, or `requirements.txt`:

```bash
docker-compose down
docker-compose build
docker-compose up -d
```

---

## Dependencies

```
pymongo
boto3
pyspark
psycopg2-binary
```

---

## License

This project is licensed under the **MIT License**.
