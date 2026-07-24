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
                'email',
                'country',
                'is_active'
            ]
        )

    df = pd.DataFrame(users)

    df = df.rename(columns={
        'id': 'user_id',
        'name': 'full_name',
        'username': 'username',
        'email': 'email',
        'country': 'country',
        'is_active': 'is_active'
    })

    df = df[['user_id', 'full_name', 'username', 'email', 'country', 'is_active']]

    df['full_name'] = df['full_name'].str.strip()
    df['country'] = df['country'].str.upper()

    logging.info(f'Prepared {len(df)} users')

    return df