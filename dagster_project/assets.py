from dagster import asset
from etl.extract import extract_users
from etl.transform import transform_users
from etl.validate import validate_users
from etl.load import load_users
from database.queries import create_tables, get_max_user_id

@asset
def users_table():
    '''Base ETL'''
    create_tables()
    max_id = get_max_user_id()
    users = extract_users(num_users=10000, start_id=max_id)
    df = transform_users(users)
    df = validate_users(df)
    load_users(df, chunk_size=1000)