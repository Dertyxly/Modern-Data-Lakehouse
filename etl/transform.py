import logging
import pandas as pd

def transform_users(users):
    logging.info('Transforming data...')

    if not users:
        logging.info('No users received from API')
        return pd.DataFrame(
            columns=[
                'user_id',
                'full_name',
                'username',
                'email'
            ]
        )

    df = pd.DataFrame(users)

    df = df.rename(columns={
        'id': 'user_id',
        'name': 'full_name',
        'username': 'username',
        'email': 'email'
    })

    df = df[['user_id', 'full_name', 'username', 'email']]

    df['full_name'] = df['full_name'].str.strip()

    df = df.drop_duplicates(subset=['user_id'])

    logging.info(f'Prepared {len(df)} users')

    return df