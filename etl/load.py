import logging

from database.connection import engine


def load_users(df):
    logging.info('Saving data to PostgreSQL...')

    df.to_sql(
        'etl_test',
        con=engine,
        if_exists='append',
        index=False
    )

    logging.info('Data Saved Successfully')