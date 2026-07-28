import os
from datetime import datetime, timedelta
from airflow.decorators import dag, task

from database.queries import create_tables, get_max_user_id
from etl.extract import extract_users
from etl.transform import transform_users
from etl.validate import validate_users
from etl.load import load_users

TMP_DIR = "/opt/airflow/dags/data_staging"
os.makedirs(TMP_DIR, exist_ok=True)

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=1)
}

@dag(
    dag_id='user_sync_etl_file_based',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=timedelta(minutes=5),
    catchup=False,
    tags=['etl', 'users', 'files']
)
def user_sync_etl_pipeline():

    @task()
    def init_db_task():
        create_tables()

    @task()
    def extract_task(run_id=None) -> str:
        max_id = get_max_user_id() or 0
        users = extract_users(num_users=5000, start_id=max_id)

        file_path = os.path.join(TMP_DIR, f"raw_users_{run_id}.json")

        import json
        with open(file_path, 'w', encoding='utf-8') as f:
            json.dump(users, f)

        return file_path

    @task()
    def transform_task(raw_file_path: str, run_id=None) -> str:
        import json
        import pandas as pd

        with open(raw_file_path, 'r', encoding='utf-8') as f:
            users = json.load(f)

        df = transform_users(users)

        transformed_path = os.path.join(TMP_DIR, f"transformed_{run_id}.parquet")
        df.to_parquet(transformed_path, index=False)

        return transformed_path

    @task()
    def validate_task(transformed_path: str, run_id=None) -> str:
        import pandas as pd

        df = pd.read_parquet(transformed_path)
        validated_df = validate_users(df)

        validated_path = os.path.join(TMP_DIR, f"validated_{run_id}.parquet")
        validated_df.to_parquet(validated_path, index=False)

        return validated_path

    @task()
    def load_task(validated_path: str):
        import pandas as pd

        df = pd.read_parquet(validated_path)
        load_users(df, chunk_size=1000)

    @task()
    def cleanup_task(file_paths: list):
        import os
        for path in file_paths:
            if os.path.exists(path):
                os.remove(path)


    db_init = init_db_task()

    raw_path = extract_task()
    transformed_path = transform_task(raw_path)
    validated_path = validate_task(transformed_path)
    load = load_task(validated_path)


    cleanup = cleanup_task([raw_path, transformed_path, validated_path])


    db_init >> raw_path
    load >> cleanup

user_sync_etl_pipeline()