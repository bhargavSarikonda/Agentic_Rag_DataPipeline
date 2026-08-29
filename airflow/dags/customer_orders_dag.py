import os
import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Ensure ETL pipeline code and plugins are importable
sys.path.append("/opt/airflow")
sys.path.append("/opt/airflow/airflow/dags")

from plugins.agentic_callbacks import agentic_failure_callback
from etl_pipeline.extractors.order_extractor import OrderExtractor
from etl_pipeline.transformers.order_transformer import OrderTransformer
from etl_pipeline.quality.data_validator import DataValidator
from etl_pipeline.loaders.postgres_loader import PostgresLoader

default_args = {
    "owner": "data_engineering",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 0, # Rely on Agentic RAG and HITL for intelligent self-healing
    "on_failure_callback": agentic_failure_callback,
}

dag = DAG(
    dag_id="customer_orders",
    default_args=default_args,
    description="Agentic Self-Healing E-Commerce Orders ETL Pipeline",
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
)

TEMP_STAGE_FILE = "/tmp/orders_staged.parquet"

def extract_orders(**context):
    conf = context.get("dag_run").conf or {}
    fixture = conf.get("fixture", None) # Allows testing bad_data fixtures dynamically
    extractor = OrderExtractor(data_dir=os.getenv("ETL_DATA_DIR", "/opt/airflow/agentic-etl-data"))
    df = extractor.extract_orders(fixture_name=fixture)
    df.to_parquet(TEMP_STAGE_FILE, index=False)
    print(f"Extracted {len(df)} orders to {TEMP_STAGE_FILE}")

def validate_orders(**context):
    import pandas as pd
    if not os.path.exists(TEMP_STAGE_FILE):
        raise FileNotFoundError(f"Staged file {TEMP_STAGE_FILE} not found.")
    df = pd.read_parquet(TEMP_STAGE_FILE)
    validator = DataValidator()
    metrics = validator.validate_orders(df)
    print(f"Validation passed: {metrics}")

def transform_orders(**context):
    import pandas as pd
    conf = context.get("dag_run").conf or {}
    deduplicate = conf.get("deduplicate", False)
    quarantine_dlq = conf.get("quarantine_dlq", False)
    column_mapping = conf.get("column_mapping", None)

    df = pd.read_parquet(TEMP_STAGE_FILE)
    transformer = OrderTransformer(column_mappings=column_mapping)
    df_clean = transformer.transform(df, deduplicate=deduplicate, quarantine_dlq=quarantine_dlq)
    df_clean.to_parquet(TEMP_STAGE_FILE, index=False)
    print(f"Transformed {len(df_clean)} orders.")

def load_orders(**context):
    import pandas as pd
    df = pd.read_parquet(TEMP_STAGE_FILE)
    loader = PostgresLoader()
    loader.load_table(df, table_name="customer_orders_clean", if_exists="append")
    print(f"Loaded {len(df)} orders to target PostgreSQL table.")

t_extract = PythonOperator(
    task_id="extract_orders",
    python_callable=extract_orders,
    provide_context=True,
    dag=dag,
)

t_validate = PythonOperator(
    task_id="validate_data",
    python_callable=validate_orders,
    provide_context=True,
    dag=dag,
)

t_transform = PythonOperator(
    task_id="transform_orders",
    python_callable=transform_orders,
    provide_context=True,
    dag=dag,
)

t_load = PythonOperator(
    task_id="load_orders",
    python_callable=load_orders,
    provide_context=True,
    dag=dag,
)

t_extract >> t_validate >> t_transform >> t_load
