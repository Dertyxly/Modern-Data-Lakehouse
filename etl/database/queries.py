import logging
from etl.database.connection import engine
from sqlalchemy import text
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
sql_path = BASE_DIR / 'sql' / 'create_tables.sql'

def create_tables():
    logging.info('Checking and creating tables if needed...')

    with open(sql_path, 'r', encoding='utf8') as file:
        sql_query = file.read()

    with engine.begin() as connection:
        connection.execute(text(sql_query))

    logging.info('Tables are ready!')

def get_max_user_id():
    with engine.connect() as conn:
        result = conn.execute(text('SELECT MAX(user_id) FROM etl_test;'))
        max_id = result.fetchone()[0]

        return max_id if max_id is not None else 0