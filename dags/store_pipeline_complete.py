"""
DAG Pipeline Completo - Store Analytics
Pipeline end-to-end: Ingestão → Staging → Marts SCD2 → Testes
"""
from datetime import datetime, timedelta
from pathlib import Path
from airflow.decorators import dag, task
from airflow.models.baseoperator import chain
from airflow.operators.empty import EmptyOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig
from cosmos.profiles import PostgresUserPasswordProfileMapping
from include.extractors.api_extractor import APIExtractor
import json
import logging

logger = logging.getLogger(__name__)

DBT_PROJECT_PATH = Path("/usr/local/airflow/include/dbt")

# Configuração de profile
profile_config = ProfileConfig(
    profile_name="store_analytics",
    target_name="dev",
    profile_mapping=PostgresUserPasswordProfileMapping(
        conn_id="postgres_default",
        profile_args={"schema": "store"}
    )
)

default_args = {
    'owner': 'data-team',
    'retries': 1,
    'retry_delay': timedelta(minutes=0.5),
    'email_on_failure': False,
    'email_on_retry': False,
}


def extract_and_load(endpoint: str, table: str):
    """
    Extrai da API e salva JSON completo no PostgreSQL (append-only)
    Args:
        endpoint: Endpoint da API
        table: Nome da tabela raw
    """
    import time
    start_time = time.time()
    
    log_data = {"endpoint": endpoint, "table": table}
    logger.info(json.dumps({"message": "Extraction started", **log_data}))
    
    try:
        extractor = APIExtractor('https://fakestoreapi.com')
        data = extractor.get(endpoint)
        
        record_count = len(data) if isinstance(data, list) else 1
        
        hook = PostgresHook(postgres_conn_id='postgres_default')
        hook.run(
            f"INSERT INTO {table} (payload) VALUES (%s)",
            parameters=(json.dumps(data),)
        )
        
        duration = time.time() - start_time
        logger.info(json.dumps({
            "message": "Extraction completed",
            "endpoint": endpoint,
            "table": table,
            "record_count": record_count,
            "duration_seconds": round(duration, 2),
            "status": "success"
        }))
        
    except Exception as e:
        duration = time.time() - start_time
        logger.error(json.dumps({
            "message": "Extraction failed",
            "endpoint": endpoint,
            "table": table,
            "error": str(e),
            "duration_seconds": round(duration, 2),
            "status": "failed"
        }))
        raise


@dag(
    dag_id='store_pipeline_complete',
    default_args=default_args,
    description='Pipeline completo: Ingestão → Staging → Marts SCD2 → Testes dbt',
    schedule='@daily',
    start_date=datetime(2025, 1, 26),
    catchup=False,
    tags=['pipeline', 'store', 'scd2'],
    max_active_runs=1,
)
def store_pipeline_complete():
    """
    Pipeline end-to-end com dbt Snapshots (SCD Type 2)
    Fluxo:
    1. Criar tabelas raw (JSONB)
    2. Extrair dados da API (paralelo)
    3. dbt staging (normalização)
    4. dbt snapshot (SCD Type 2 automático)
    5. dbt marts (dimensional + fatos)
    6. dbt test (validações completas)
    """
    # ========================================
    # 1. INGESTÃO - Criar tabelas raw
    # ========================================
    create_raw_tables = SQLExecuteQueryOperator(
        task_id='create_raw_tables',
        conn_id='postgres_default',
        sql="""
            -- Schema raw
            CREATE SCHEMA IF NOT EXISTS raw;
            
            -- Produtos
            CREATE TABLE IF NOT EXISTS raw.raw_store__products (
                id SERIAL PRIMARY KEY,
                payload JSONB NOT NULL,
                extracted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_products_extracted_at 
            ON raw.raw_store__products(extracted_at);
            
            -- Categorias
            CREATE TABLE IF NOT EXISTS raw.raw_store__categories (
                id SERIAL PRIMARY KEY,
                payload JSONB NOT NULL,
                extracted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_categories_extracted_at 
            ON raw.raw_store__categories(extracted_at);
            
            -- Usuários
            CREATE TABLE IF NOT EXISTS raw.raw_store__users (
                id SERIAL PRIMARY KEY,
                payload JSONB NOT NULL,
                extracted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_users_extracted_at 
            ON raw.raw_store__users(extracted_at);
            
            -- Carrinhos
            CREATE TABLE IF NOT EXISTS raw.raw_store__carts (
                id SERIAL PRIMARY KEY,
                payload JSONB NOT NULL,
                extracted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
            );
            CREATE INDEX IF NOT EXISTS idx_carts_extracted_at 
            ON raw.raw_store__carts(extracted_at);
        """,
    )
    
    # ========================================
    # 2. EXTRAÇÃO - Tasks paralelas
    # ========================================
    @task(task_id='extract_products', retries=1)
    def extract_products():
        """Extrai produtos da Fake Store API"""
        return extract_and_load('products', 'raw.raw_store__products')
    
    @task(task_id='extract_categories', retries=1)
    def extract_categories():
        """Extrai categorias da Fake Store API"""
        return extract_and_load('products/categories', 'raw.raw_store__categories')
    
    @task(task_id='extract_users', retries=1)
    def extract_users():
        """Extrai usuários da Fake Store API"""
        return extract_and_load('users', 'raw.raw_store__users')
    
    @task(task_id='extract_carts', retries=1)
    def extract_carts():
        """Extrai carrinhos da Fake Store API"""
        return extract_and_load('carts', 'raw.raw_store__carts')
    
    # ========================================
    # 3. WAIT - Aguarda todas extrações
    # ========================================
    wait_extractions = EmptyOperator(
        task_id='wait_extractions',
        trigger_rule='all_done'
    )
    
    # ========================================
    # 4. DBT RUN - Staging + Marts
    # ========================================
    dbt_run = DbtTaskGroup(
        group_id="dbt_run",
        project_config=ProjectConfig(
            dbt_project_path=DBT_PROJECT_PATH,
        ),
        profile_config=profile_config,
        operator_args={
            "dbt_task": "run",
        },
    )
    
    # ========================================
    # 6. ORQUESTRAÇÃO - Pipeline Completo
    # ========================================
    chain(
        create_raw_tables,
        [extract_products(), extract_categories(), extract_users(), extract_carts()],
        wait_extractions,
        dbt_run
    )


store_pipeline_complete()
