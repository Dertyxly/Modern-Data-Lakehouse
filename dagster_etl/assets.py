import pandas as pd
from dagster import asset, AssetExecutionContext

from etl.config import init_logging
from etl.extract import extract_users
from etl.transform import transform_users
from etl.validate import validate_users
from etl.load import load_users
from etl.database.queries import create_tables, get_max_user_id


@asset(description="Сырые пользователи из Faker в виде pandas DataFrame")
def users_raw(context: AssetExecutionContext) -> pd.DataFrame:
    init_logging()
    create_tables()
    max_id = get_max_user_id()
    context.log.info(f"Текущий max user_id: {max_id}")

    users = extract_users(num_users=10000, start_id=max_id)
    df = pd.DataFrame(users)

    context.log.info(f"Extract вернул {len(df)} строк")
    return df


@asset(description="Нормализованные пользователи: переименованные колонки, очищенные строки")
def users_transformed(context: AssetExecutionContext, users_raw: pd.DataFrame) -> pd.DataFrame:
    context.log.info(f"На входе {len(users_raw)} строк")

    df = transform_users(users_raw.to_dict("records"))

    context.log.info(f"После transform: {len(df)} строк, колонки: {list(df.columns)}")
    return df


@asset(description="Провалидированные пользователи: без дубликатов и без пустых country")
def users_validated(context: AssetExecutionContext, users_transformed: pd.DataFrame) -> pd.DataFrame:
    context.log.info(f"На входе {len(users_transformed)} строк")

    df = validate_users(users_transformed)

    context.log.info(f"После validate: {len(df)} строк")
    return df


@asset(description="Загрузка очищенных пользователей в PostgreSQL (таблица etl_test)")
def users_table(context: AssetExecutionContext, users_validated: pd.DataFrame) -> None:
    context.log.info(f"Загружаю {len(users_validated)} строк в БД")

    create_tables()
    load_users(users_validated, chunk_size=1000)

    context.log.info("Загрузка завершена")