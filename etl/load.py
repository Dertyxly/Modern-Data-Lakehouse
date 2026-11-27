import logging
import pandas as pd
from etl.database.connection import engine


def load_users(df: pd.DataFrame, chunk_size: int = 250):
    logging.info(f'Preparing to load {len(df)} users into the database...')

    if df.empty:
        logging.warning('No data to load.')
        return

    try:
        total_rows = len(df)

        logging.info(f'Starting batch load (chunk size: {chunk_size})...')

        df.to_sql(
            name='etl_test',
            con=engine,
            if_exists='append',
            index=False,
            chunksize=chunk_size
        )

        logging.info(f'Successfully loaded all {total_rows} rows in chunks of {chunk_size}.')

    except Exception as e:
        logging.error('Error occurred during loading data to PostgreSQL:')
        raise e

