# 🚀 Rick and Morty Enterprise ETL Pipeline

An end-to-end modern Data Engineering pipeline for extracting, transforming, and loading data using the Rick and Morty API. Built with Python, Apache Airflow, dbt, PostgreSQL, and ClickHouse.

## 🏗 Architecture

The project implements a modern ELT (Extract, Load, Transform) + OLAP architecture:

1. **Extract & Load (Python/Pandas)**: Data is fetched from the REST API, validated using `Pydantic` (for data quality assurance), and loaded as raw JSON strings into a transactional database.
2. **Transform (dbt)**: Raw data in PostgreSQL is transformed into a Kimball Star Schema (Fact and Dimension tables) using SQL models.
3. **Analytics Sync (ClickHouse)**: High-performance federated queries (`postgresql(...)` table function) are used to synchronize the processed Data Mart directly into ClickHouse, a columnar OLAP database optimized for BI and dashboards.
4. **Orchestration (Apache Airflow)**: The entire workflow is managed by a Master DAG in Airflow, executing the steps sequentially and reliably.
5. **CI/CD (GitHub Actions)**: Every commit is validated by `flake8` and unit-tested by `pytest` automatically.

## 🛠 Tech Stack
- **Languages**: Python 3.11, SQL
- **Orchestrator**: Apache Airflow 2.8
- **Transformations**: dbt (Data Build Tool)
- **Databases**: PostgreSQL 15 (Transactional / Core), ClickHouse (OLAP / Analytics)
- **Data Validation**: Pydantic
- **Containerization**: Docker & Docker Compose
- **CI/CD**: GitHub Actions, Pytest, Flake8

## 🚀 How to Run Locally

### Prerequisites
Make sure you have [Docker](https://www.docker.com/) and Docker Compose installed.

### Start the Infrastructure
   Start the Docker containers:
   ```bash
   docker-compose up -d
   ```
   *This will download the images for Airflow, PostgreSQL, and ClickHouse, and install all required python dependencies (like `dbt-postgres` and `clickhouse-connect`) inside the Airflow scheduler.*

### Trigger the Pipeline
1. Navigate to the Airflow Web UI at [http://localhost:8080](http://localhost:8080).
2. Log in with credentials: `admin` / `admin`.
3. Locate the `rick_and_morty_enterprise_etl` DAG.
4. Unpause it and manually trigger the execution.
5. Watch the graph view to see the magic happen!

## 🧪 Testing

The project uses `pytest` for unit testing and `flake8` for linting.
To run the tests locally:
```bash
python -m venv venv
venv\Scripts\activate
pip install -r requirements.txt
pip install pytest flake8
pytest tests/
```

## 📁 Repository Structure
- `/dags`: Airflow DAGs and Python extraction/loading scripts.
- `/dbt_project`: dbt models (staging, core schemas) and configuration.
- `/tests`: Pytest unit tests for data validation logic.
- `docker-compose.yml`: Infrastructure as Code configuration.
- `.github/workflows/ci.yml`: GitHub Actions pipeline configuration.
