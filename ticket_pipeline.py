from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
import os

# Constants
CSV_PATH = '/opt/airflow/data/ticket_dump.csv'  # adjust for your environment
DB_CONFIG = {
    'host': 'postgres',
    'dbname': 'your_db',
    'user': 'your_user',
    'password': 'your_password',
    'port': '5432'
}

TABLE_NAME = 'raw_incidents'

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5)
}

dag = DAG(
    dag_id='ticket_pipeline_dag',
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule_interval='@daily',  # once every 24 hours
    catchup=False,
    description='Ingest CSV, run DBT, validate transformations'
)

# Task 1: Ingest CSV into Postgres
def ingest_csv_to_postgres():
    conn = psycopg2.connect(**DB_CONFIG)
    cur = conn.cursor()

    # Optional: Drop and recreate table (simplified schema)
    cur.execute(f'''
        DROP TABLE IF EXISTS {TABLE_NAME};
        CREATE TABLE {TABLE_NAME} (
            inc_business_service TEXT,
            inc_category TEXT,
            inc_number TEXT PRIMARY KEY,
            inc_priority TEXT,
            inc_sla_due TIMESTAMP,
            inc_sys_created_on TIMESTAMP,
            inc_resolved_at TIMESTAMP,
            inc_assigned_to TEXT,
            inc_state TEXT,
            inc_cmdb_ci TEXT,
            inc_caller_id TEXT,
            inc_short_description TEXT,
            inc_assignment_group TEXT,
            inc_close_code TEXT,
            inc_close_notes TEXT
        );
    ''')

    df = pd.read_csv(CSV_PATH)
    for _, row in df.iterrows():
        cur.execute(f'''
            INSERT INTO {TABLE_NAME} VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (inc_number) DO NOTHING;
        ''', tuple(row))

    conn.commit()
    cur.close()
    conn.close()

ingest_task = PythonOperator(
    task_id='ingest_csv_to_postgres',
    python_callable=ingest_csv_to_postgres,
    dag=dag
)

# Task 2: Run DBT Models
run_dbt = BashOperator(
    task_id='run_dbt_models',
    bash_command='cd /opt/airflow/dbt/ticket_project && dbt run',
    dag=dag
)

# Task 3: Validate DBT run (optional check)
validate_dbt = BashOperator(
    task_id='validate_dbt_run',
    bash_command='cd /opt/airflow/dbt/ticket_project && dbt test',
    dag=dag
)

# Task 4: End marker
end = EmptyOperator(
    task_id='end',
    dag=dag
)

# DAG Orchestration
ingest_task >> run_dbt >> validate_dbt >> end
