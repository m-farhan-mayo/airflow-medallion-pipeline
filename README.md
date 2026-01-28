# Data Engineering Project 1A: File-Based Batch Pipeline

This project implements a robust batch data processing pipeline using **Apache Airflow**, **dbt (Data Build Tool)**, **DuckDB**, and **Docker**. It simulates a real-world ETL workflow that ingests raw event data, cleans it, and transforms it into analytical tables.

## 🚀 Project Overview

The pipeline processes event data through a **Medallion Architecture**:

1.  **Bronze Layer (Raw)**: Ingests raw CSV data into JSON Lines format.
2.  **Silver Layer (Cleaned)**: Cleaning, formatting, and validation of raw data, stored as CSV.
3.  **Gold Layer (Aggregated)**: Analytical transformations using **dbt** to create business-ready tables in **DuckDB**.

### 🛠 Tech Stack
-   **Orchestration**: [Apache Airflow](https://airflow.apache.org/) (Running in Docker)
-   **Processing**: Python 3.12 (Pandas)
-   **Transformation**: [dbt Core](https://www.getdbt.com/) & [DuckDB](https://duckdb.org/)
-   **Containerization**: Docker & Docker Compose

---

## 📂 Project Structure

```
project-1a-file-batch/
├── airflow/                 # Docker infrastructure for Airflow
│   ├── docker-compose.yml   # Airflow services definition
│   └── requirements.txt     # Python dependencies for Airflow (dbt, pandas)
├── app/                     # ETL Application Code
│   ├── pipeline_tasks.py    # Main task logic (ingest, transform, build headers)
│   ├── sources/             # Data reading logic
│   ├── transform/           # Data cleaning logic
│   └── utils/               # Configuration helpers
├── config/
│   └── pipeline.yaml        # Main configuration file
├── dags/
│   └── project_1a_dag.py    # Airflow DAG definition
├── data/                    # Local storage for data layers
│   ├── events.csv           # Source data
│   ├── bronze/              # Bronze layer (JSONL)
│   ├── silver/              # Silver layer (CSV)
│   └── gold/                # Gold layer (DuckDB)
├── dbt/                     # dbt Project
│   ├── project_1a/          # dbt models and sources
│   └── profiles.yml         # dbt connection profile
└── .env                     # Environment variables
```

---

## ⚙️ Setup & Installation

### Prerequisites
-   **Docker Desktop** (running)
-   **Python 3.10+** (optional, for local dev)

### 1. Configure Environment
Ensure the `.env` file represents your local paths correctly. For Docker usage, verify `CSV_SOURCE_PATH` uses forward slashes.

```bash
# .env example
CSV_SOURCE_PATH=data/events.csv
BRONZE_PATH=data/bronze/events_raw.json
SILVER_PATH=data/silver/events_clean.csv
DBT_PROJECT_PATH=dbt
```

### 2. Start Airflow Environment
The project uses Docker Compose to spin up Airflow Webserver, Scheduler, and Postgres.

```bash
cd airflow
docker compose up -d
```
*Note: This will install necessary Python packages (dbt-core, dbt-duckdb, pandas) on the first run, which may take a few minutes.*

### 3. Access Airflow UI
Once the containers are healthy (check with `docker ps`):
-   **URL**: [http://localhost:8080](http://localhost:8080)
-   **Username**: `admin`
-   **Password**: `admin`

---

## ▶️ Usage

1.  **Login** to Airflow.
2.  Enable the DAG named **`project_1a_file_batch`** by toggling the switch to "On".
3.  Click the **Trigger DAG** (simulation play button) to start a manual run.
4.  Monitor the Graph view to see tasks execute:
    -   `ingest_bronze`: Reads `data/events.csv` → Writes `data/bronze/events_raw.json`
    -   `transform_silver`: Cleans data → Writes `data/silver/events_clean.csv`
    -   `build_gold`: Runs `dbt run` → Updates `data/gold/project_1a.duckdb`

### Querying the Gold Layer
You can query the final results using the DuckDB CLI or python:

```bash
duckdb data/gold/project_1a.duckdb "SELECT * FROM gold_event_summary"
```

---


---

## 📝 Comprehensive Code Breakdown

This section provides a detailed explanation of every key file in the project to help you understand "how" and "why" things work.

### 1. Orchestration Layer (Airflow)

#### 📄 `dags/project_1a_dag.py`
**Purpose**: Defines the Airflow DAG (Directed Acyclic Graph) that orchestrates the pipeline.
-   **Dependencies**: Imports `datetime`, `timedelta` (for scheduling), and `PythonOperator` (to run Python code).
-   **Task Definition**:
    -   `default_args`: Sets default properties like the owner (`Farhan`) and retry logic (`retries: 1`, `retry_delay: 300s`).
    -   `DAG(...)`: Initializes the DAG named `project_1a_file_batch`. `schedule_interval=None` means it only runs when manually triggered.
-   **Operators**: Creates three tasks (`t1`, `t2`, `t3`) that call specific Python functions from `app.pipeline_tasks`.
-   **Workflow**: `t1 >> t2 >> t3` ensures tasks run sequentially: Ingest → Transform → Build Gold.

#### 📄 `airflow/docker-compose.yml`
**Purpose**: Defines the Docker environment.
-   **Services**:
    -   `postgres`: Metadata database for Airflow.
    -   `airflow-webserver`: The UI you access at port 8080.
    -   `airflow-scheduler`: The heart of Airflow that triggers tasks.
    -   `airflow-init`: A helper service that runs once to initialize the DB and create the admin user.
-   **Volumes**: Maps local project folders (`dags/`, `app/`, `data/`) into the container at `/opt/airflow/`. This allows Airflow to see your code and data.
-   **Environment**: Sets `PYTHONPATH: /opt/airflow` so Python can find your custom `app` module.

#### 📄 `airflow/requirements.txt`
**Purpose**: Python package dependencies.
-   Lists `pandas`, `dbt-core`, `dbt-duckdb`, etc.
-   These are installed automatically via the `entrypoint` in `docker-compose.yml` when containers start.

---

### 2. Application Logic (Python)

#### 📄 `app/pipeline_tasks.py`
**Purpose**: The "Main Controller" file containing the Python functions called by the Airflow DAG.
-   **`ingest_bronze()`**:
    1.  Loads config to find file paths.
    2.  Calls `read_csv_source()` to validate and read the input CSV.
    3.  Writes the data to a JSON Lines file in `data/bronze/`. This format is often better for "Bronze" raw ingestion.
-   **`transform_silver()`**:
    1.  Reads the Bronze JSON file into a Pandas DataFrame.
    2.  Calls `clean_events(df)` to apply business rules.
    3.  Writes the cleaned data to `data/silver/events_clean.csv`.
-   **`build_gold()`**:
    1.  Finds the `dbt` executable using `shutil.which('dbt')` (needed because we are in Docker).
    2.  Runs `dbt clean` to clear old artifacts.
    3.  Runs `dbt run` using `subprocess.run()`, triggering the SQL transformations defined in the dbt project.

#### 📄 `app/sources/csv_source.py`
**Purpose**: Wraps CSV reading logic with validation.
-   **`read_csv_source(path)`**:
    -   Checks if file exists and has `.csv` extension.
    -   Reads it using `pd.read_csv`.
    -   Returns a DataFrame or raises specific errors (`FileNotFoundError`, `ValueError`).

#### 📄 `app/transform/clean.py`
**Purpose**: Contains the specific data cleaning rules (Business Logic).
-   **`clean_events(df)`**:
    -   **Deduplication**: `df.drop_duplicates()`.
    -   **Regex Cleaning**: Removes non-numeric characters from `amount` and `session_duration` (e.g., "$100" -> "100").
    -   **Type Safety**: Converts columns to `float`, `string`, or `datetime` specifically, handling errors with `coerce` (turning bad data into NaNs).
    -   **Validation**: Drops rows where `event_id` or `user_id` is missing.
    -   **Sorting**: Orders data by event and timestamp.

#### 📄 `app/utils/config.py`
**Purpose**: Configuration management.
-   **`load_config()`**:
    -   Reads `config/pipeline.yaml`.
    -   Injects environment variables (from `.env`) into the config using placeholders like `${CSV_SOURCE_PATH}`.
    -   Returns a dictionary for easy access.

---

### 3. Transformation Layer (dbt)

#### 📄 `dbt/profiles.yml`
**Purpose**: Tells dbt how to connect to the database.
-   **Profile**: `project_1a`.
-   **Target**: `dev` (DuckDB).
-   **Path**: `../data/gold/project_1a.duckdb`. The path is relative to the `dbt/` execution directory.

#### 📄 `dbt/project_1a/models/sources.yml`
**Purpose**: Defines the inputs (sources) for dbt.
-   **Source**: `silver`.
-   **Table**: `events`.
-   **External Location**: `'../data/silver/events_clean.csv'`. This tells DuckDB to treat the CSV file as a table named `silver.events`.

#### 📄 `dbt/project_1a/models/gold/gold_event_summary.sql`
**Purpose**: The actual SQL transformation logic.
-   **Materialization**: `table` (creates a physical table).
-   **Logic**:
    -   Selects from `{{ source('silver', 'events') }}`.
    -   Aggregates (`GROUP BY event_type`) to count distinct users and total events.
    -   Calculates the time range (`MIN/MAX timestamp`).
    -   Results in a high-level summary table suitable for reporting.

---

### 4. Configuration

#### 📄 `config/pipeline.yaml`
**Purpose**: Defines structure of the pipeline configuration.
-   Uses placeholders like `${CSV_SOURCE_PATH}` to decouple code from specific file paths.

#### 📄 `.env`
**Purpose**: Stores environment-specific variables.
-   Defines the actual paths (`data/events.csv`, etc.).
-   This file is **crucial** for Docker, as it allows us to change paths without changing code.


---

## �🔧 Troubleshooting

-   **"dbt executable not found"**: Ensure the containers were built successfully. Run `docker compose up -d --build` in the `airflow` directory.
-   **DAG Import Errors**: Check `docker compose logs airflow-webserver`. Ensure `__init__.py` files exist in `app/` directories and `PYTHONPATH` is set in `docker-compose.yml`.
-   **Path Issues**: Remember that `docker-compose.yml` mounts local folders to `/opt/airflow/`. Always use relative paths (`../data/`) in dbt sources to ensure compatibility with Docker.
