import logging
import clickhouse_connect

# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger("ClickHouseSync")

class ClickHouseSyncer:
    """Класс для синхронизации витрин из PostgreSQL в аналитическую ClickHouse."""
    
    def __init__(self, host='localhost', port=8123, username='airflow', password='airflow'):
        logger.info(f"Connecting to ClickHouse at {host}:{port}...")
        self.client = clickhouse_connect.get_client(
            host=host, 
            port=port, 
            username=username, 
            password=password
        )
        logger.info("Connected successfully!")
        
    def sync_fact_table(self):
        logger.info("Starting sync of 'fact_character_appearances' from Postgres to ClickHouse...")
        
        # 1. Создаем таблицу в ClickHouse.
        # Движок MergeTree - это основа мощи ClickHouse. Он позволяет сжимать данные
        # и невероятно быстро выполнять агрегации (SUM, COUNT) по ключу сортировки.
        create_table_query = """
        CREATE TABLE IF NOT EXISTS fact_character_appearances_ch (
            character_id UInt32,
            episode_id UInt32
        ) ENGINE = MergeTree()
        ORDER BY (episode_id, character_id)
        """
        self.client.command(create_table_query)
        
        # 2. Очищаем таблицу перед загрузкой (чтобы не было дублей при повторных запусках)
        self.client.command("TRUNCATE TABLE IF EXISTS fact_character_appearances_ch")
        
        # 3. Напрямую копируем данные из Postgres в ClickHouse!
        # Функция postgresql() заставляет сам ClickHouse пойти в Postgres,
        # выполнить там SELECT и забрать данные без участия питона. Это супер-быстро.
        # Обрати внимание: 'data_pipeline_db' - это имя контейнера Postgres в нашей сети Docker.
        sync_query = """
        INSERT INTO fact_character_appearances_ch
        SELECT * FROM postgresql('data_pipeline_db:5432', 'airflow', 'fact_character_appearances', 'airflow', 'airflow')
        """
        
        logger.info("Executing federated query (Postgres -> ClickHouse)...")
        self.client.command(sync_query)
        
        # Проверяем, сколько строк загрузилось
        count = self.client.command("SELECT COUNT(*) FROM fact_character_appearances_ch")
        logger.info(f"Successfully synced {count} rows to ClickHouse!")

if __name__ == "__main__":
    # Для локального запуска
    syncer = ClickHouseSyncer()
    syncer.sync_fact_table()
