from datetime import datetime, timedelta
from airflow.decorators import dag, task

from database.queries import create_tables, get_max_user_id
from etl.extract import extract_users
from etl.transform import transform_users
from etl.validate import validate_users
from etl.load import load_users

default_args = {
    'owner': 'airflow',
    'retries': 2,
    'retry_delay': timedelta(minutes=1)
}

@dag(
    dag_id='user_sync_etl',
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule_interval=timedelta(minutes=5),
    catchup=False,
    tags=['etl', 'users']
)
def user_sync_etl_pipeline():

    @task()
    def init_db_task():
        create_tables()

    @task()
    def extract_task():
        max_id = get_max_user_id()
        users = extract_users(num_users=5000, start_id=max_id)
        return users

    @task()
    def transform_task(users):
        df = transform_users(users)
        return df

    @task()
    def validate_task(df):
        validated_df = validate_users(df)
        return validated_df

    @task()
    def load_task(df):
        load_users(df, chunk_size=1000)

    db_init = init_db_task()

    raw_users = extract_task()
    transformed_df = transform_task(raw_users)
    validated_df = validate_task(transformed_df)

    db_init >> load_task(validated_df)

user_sync_etl_pipeline()
