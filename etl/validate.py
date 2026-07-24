import logging
import pandas as pd

def validate_users(df: pd.DataFrame) -> pd.DataFrame:
    logging.info('Starting Data Quality validation...')

    if df.empty:
        logging.warning('DataFrame is empty. Nothing to validate.')
        return df

    initial_len = len(df)
    df = df.drop_duplicates(subset=['user_id'])
    dup_count = initial_len - len(df)
    if dup_count > 0:
        logging.warning(f'Validation: Dropped {dup_count} duplicate rows.')


    current_len = len(df)
    df = df.dropna(subset=['country'])
    null_count = current_len - len(df)
    if null_count > 0:
        logging.warning (f'Validation: Dropped {null_count} rows due to missing country.')

    logging.info(f'Validation passed. Remaining rows: {len(df)}')

    return df