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

    df = df.drop_duplicates(subset=['user_id'])

    initial_count = len(df)
    df = df.dropna(subset=['country'])
    dropped_count = initial_count - len(df)

    if dropped_count > 0:
        logging.warning(
            f'Dropped {dropped_count} rows due to missing country (NULL VALIDATION)'
        )

    df['full_name'] = df['full_name'].str.strip()
    df['country'] = df['country'].str.upper()

    logging.info(f'Prepared {len(df)} users')

    return df