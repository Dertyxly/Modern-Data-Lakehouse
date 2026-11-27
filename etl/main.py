import logging
import requests

from etl.config import init_logging

from etl.database.queries import create_tables, get_max_user_id

from etl.extract import extract_users
from etl.transform import transform_users
from etl.validate import validate_users
from etl.load import load_users

def main():
    init_logging()

    try:
        logging.info('ETL started...')

        create_tables()

        max_id = get_max_user_id()
        logging.info(f'Current maximum ID in database: {max_id}')

        users = extract_users(num_users=10000, start_id=max_id)

        df = transform_users(users)

        df = validate_users(df)

        load_users(df, chunk_size=1000)

        logging.info('ETL finished successfully')

    except requests.exceptions.Timeout:
        logging.error('API timeout')

    except requests.exceptions.ConnectionError:
        logging.error('Connection error')

    except Exception as e:
        logging.exception('Unexpected error occurred during ETL pipeline:')

if __name__ == '__main__':
    main()