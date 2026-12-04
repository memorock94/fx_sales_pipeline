# End-to-End Multi-Currency Sales & Risk Pipeline (PySpark + Airflow)

A production-style data engineering pipeline that ingests legacy pipe-delimited mainframe sales dumps (`.dat`), enriches them with live foreign exchange rates from a REST API, processes and validates 50,000+ transactions in PySpark, and serves real-time KPIs through a lightweight Python web dashboard.

## Pipeline Orchestration & Dashboard Preview

### Apache Airflow DAG Execution
![Airflow DAG Graph](assets/fx_sales_airflow.png)

### Live Sales & Risk Dashboard
![Dashboard Preview](assets/fx_sales_streamlit.png)

---

## Architecture & Engineering Highlights
1. **Mainframe Ingestion (`jobs/generate_data.py`)**: Simulates nightly pipe-delimited `.dat` exports containing `HDR`/`DTL`/`TRL` control records, inconsistent regional casing/whitespace (`BAJIO`, `CDMX`, `NORTE`, `SUR`), multi-currency transactions (`USD`, `EUR`, `MXN`), and ~1% corrupted/null amounts.
2. **REST API Ingestion (`jobs/fetch_fx_rates.py`)**: Fetches live `USD` and `EUR` to `MXN` exchange rates from the Frankfurter API with fallback resilience.
3. **Distributed PySpark ETL (`jobs/spark_transform.py`)**:
   - Enforces explicit `StructType` schemas on raw flat files to avoid expensive schema inference.
   - Filters control records, standardizes string fields, and flags missing values for data quality auditing.
   - Uses a **broadcast join** (`F.broadcast`) to enrich 50,000 sales records with live FX rates without shuffle overhead.
   - Categorizes transactions into `STANDARD`, `HIGH_VALUE` (`>= 100,000 MXN`), and `DATA_ERROR`.
4. **Orchestration (`dags/fx_sales_dag.py` + `docker-compose.yaml`)**: Containerized Apache Airflow DAG scheduling parallel ingestion tasks followed by PySpark transformation with automated retries.
5. **Zero-Dependency Web Dashboard (`app.py`)**: Lightweight Python HTTP server displaying total MXN revenue, regional performance, risk-tier breakdowns, and sample enriched transactions.

---

## How to Run

### Option A: Run with Docker + Apache Airflow (Recommended)
```bash
docker compose up --build
```
Open `http://localhost:8080` (`admin` / `admin`), enable **`fx_sales_daily_pipeline`**, and trigger a run.

### Option B: Run Locally via Python
```bash
python jobs/generate_data.py
python jobs/fetch_fx_rates.py
python jobs/spark_transform.py
python app.py
```
Open `http://localhost:8501` in your browser.
