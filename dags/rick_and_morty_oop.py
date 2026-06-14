import logging
import requests
import pandas as pd
from typing import List, Dict, Any
from pydantic import BaseModel, ValidationError
from sqlalchemy import create_engine, text, inspect
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# Импортируем наш скрипт синхронизации
from clickhouse_sync import ClickHouseSyncer

# --- Настройка логирования (Logging) ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("RickAndMortyPipeline")

# --- 1. Классы для Валидации Данных (Pydantic) ---
class CharacterSchema(BaseModel):
    id: int
    name: str
    status: str
    species: str
    gender: str
    origin: Dict[str, str]
    location: Dict[str, str]
    episode: List[str]

class DataValidator:
    def validate_and_format(self, raw_data: List[Dict[str, Any]]) -> pd.DataFrame:
        logger.info("Validating data with Pydantic...")
        valid_records = []
        for item in raw_data:
            try:
                char = CharacterSchema(**item)
                valid_records.append({
                    'id': char.id,
                    'name': char.name,
                    'status': char.status,
                    'species': char.species,
                    'gender': char.gender,
                    'origin': str(char.origin),
                    'location': str(char.location),
                    'episode': str(char.episode)
                })
            except ValidationError as e:
                logger.warning(f"Skipping invalid record ID {item.get('id')}: {e}")
                
        logger.info(f"Validation complete. {len(valid_records)} valid records.")
        return pd.DataFrame(valid_records)

# --- 2. Классы для Extract и Load ---
class RickAndMortyExtractor:
    def __init__(self, api_url: str):
        self.api_url = api_url

    def fetch_characters(self) -> List[Dict[str, Any]]:
        logger.info(f"Fetching data from {self.api_url}")
        response = requests.get(self.api_url)
        response.raise_for_status()
        data = response.json().get('results', [])
        logger.info(f"Successfully fetched {len(data)} characters.")
        return data

class PostgresLoader:
    def __init__(self, engine):
        self.engine = engine

    def load(self, df: pd.DataFrame, table_name: str):
        logger.info(f"Loading {len(df)} records into '{table_name}' table...")
        
        # Вместо DROP TABLE (который делает pandas при if_exists='replace')
        # мы используем TRUNCATE, чтобы не удалять таблицу, от которой зависит dbt View
        inspector = inspect(self.engine)
        if inspector.has_table(table_name):
            with self.engine.begin() as conn:
                conn.execute(text(f"TRUNCATE TABLE {table_name} CASCADE;"))
                
        df.to_sql(table_name, self.engine, if_exists='append', index=False)
        logger.info(f"Successfully loaded data into '{table_name}'.")

# --- 3. Airflow DAG (Оркестрация) ---
DB_USER = 'airflow'
DB_PASSWORD = 'airflow'
DB_HOST = 'postgres'  # Контейнер базы данных
DB_PORT = '5432'
DB_NAME = 'airflow'

db_engine = create_engine(f'postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}')

def run_extract_and_load():
    logger.info("=== STARTING EXTRACT & LOAD ===")
    extractor = RickAndMortyExtractor("https://rickandmortyapi.com/api/character")
    raw_data = extractor.fetch_characters()
    
    validator = DataValidator()
    df_valid = validator.validate_and_format(raw_data)
    
    loader = PostgresLoader(db_engine)
    loader.load(df_valid, 'raw_characters')
    logger.info("=== EXTRACT & LOAD FINISHED ===")

def run_sync_to_clickhouse():
    logger.info("=== STARTING CLICKHOUSE SYNC ===")
    # Используем имя контейнера clickhouse, так как скрипт теперь будет запущен внутри контейнера Airflow
    syncer = ClickHouseSyncer(host='analytics_db', port=8123, username='airflow', password='airflow')
    syncer.sync_fact_table()
    logger.info("=== CLICKHOUSE SYNC FINISHED ===")

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

with DAG(
    dag_id='rick_and_morty_enterprise_etl',
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily',
    catchup=False,
    tags=['enterprise', 'oop', 'dbt', 'clickhouse'],
) as dag:

    # Задача 1: Забор сырых данных из API в Postgres (Python)
    task_extract_load = PythonOperator(
        task_id='extract_and_load_api_data',
        python_callable=run_extract_and_load,
    )

    # Задача 2: Трансформация данных в Postgres (dbt)
    task_dbt_transform = BashOperator(
        task_id='dbt_transform_models',
        # Идем в примонтированную папку проекта и запускаем dbt
        # Флаг --target-path /tmp нужен, чтобы dbt не пытался писать кэш в примонтированную из Windows папку
        bash_command='cd /opt/airflow/dbt_project && dbt run --profiles-dir . --target-path /tmp/dbt_target'
    )

    # Задача 3: Перенос витрины из Postgres в ClickHouse (Python)
    task_sync_clickhouse = PythonOperator(
        task_id='sync_fact_to_clickhouse',
        python_callable=run_sync_to_clickhouse,
    )

    # Устанавливаем строгую зависимость (Оркестрация)
    task_extract_load >> task_dbt_transform >> task_sync_clickhouse
