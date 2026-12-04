from datetime import datetime, timezone
import json
import logging
import os
import uuid

import trino

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)

TARGET_CATALOG = "iceberg"
TARGET_SCHEMA = "bronze"
TARGET_TABLE_NAME = "br_orders"
TARGET_TABLE = f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE_NAME}"
BRONZE_COLUMNS = ("raw_payload", "_ingested_at", "_batch_id")

_BRONZE_ENSURED_FOR: str | None = None


def ensure_bronze_table(cursor, force: bool = False) -> None:
  """Создаёт схему и таблицу бронзового слоя, если их ещё нет, не чаще 1 раза на процесс."""
  global _BRONZE_ENSURED_FOR
  if not force and _BRONZE_ENSURED_FOR == TARGET_TABLE:
    return

  schema_fqn = f"{TARGET_CATALOG}.{TARGET_SCHEMA}"
  columns_ddl = ", ".join(f"{col} VARCHAR" for col in BRONZE_COLUMNS)

  schema_ddl = f"CREATE SCHEMA IF NOT EXISTS {schema_fqn}"
  table_ddl = (
      f"CREATE TABLE IF NOT EXISTS {TARGET_TABLE} ("
      f"{columns_ddl}"
      ") WITH (format = 'PARQUET')"
  )

  cursor.execute(schema_ddl)
  cursor.execute(table_ddl)
  _BRONZE_ENSURED_FOR = TARGET_TABLE
  logging.info("Ensured schema and table exist: %s", TARGET_TABLE)


def get_trino_connection():
  """Подключается к Trino, каталог и схема берутся из констант модуля."""
  return trino.dbapi.connect(
      host=os.getenv("TRINO_HOST", "localhost"),
      port=int(os.getenv("TRINO_PORT", "8080")),
      user=os.getenv("TRINO_USER", "admin"),
      catalog=os.getenv("TRINO_CATALOG", TARGET_CATALOG),
      schema=os.getenv("TRINO_SCHEMA", TARGET_SCHEMA),
  )


def _sql_str(val: str) -> str:
  """Экранирует одинарные кавычки для безопасной вставки строки в Trino SQL."""
  escaped = val.replace("'", "''")
  return f"'{escaped}'"


def load_raw_json_to_bronze(
    records: list[dict],
    batch_id: str | None = None,
    chunk_size: int = 1000,
) -> int:
  """Загружает нераспакованные JSON-записи в целевую таблицу бронзового слоя как сырой payload
  с техническими метаданными (_ingested_at, _batch_id).
  """
  if not records:
    raise ValueError("Передан пустой список записей — загрузка отменена.")

  actual_batch_id = batch_id or uuid.uuid4().hex[:8]
  ingested_at = datetime.now(timezone.utc).isoformat()

  conn = get_trino_connection()
  cursor = conn.cursor()
  ensure_bronze_table(cursor)

  col_list_sql = ", ".join(BRONZE_COLUMNS)
  total_inserted = 0
  for start in range(0, len(records), chunk_size):
    chunk = records[start : start + chunk_size]
    values_rows = []
    for rec in chunk:
      raw_json_str = json.dumps(rec, ensure_ascii=False)
      row_values = (
          _sql_str(raw_json_str),
          _sql_str(ingested_at),
          _sql_str(actual_batch_id),
      )
      row_sql = f"({', '.join(row_values)})"
      values_rows.append(row_sql)

    sql = (
        f"INSERT INTO {TARGET_TABLE} ({col_list_sql}) VALUES\n"
        + ",\n".join(values_rows)
    )
    cursor.execute(sql)
    total_inserted += len(chunk)
    logging.info(
        f"Inserted {total_inserted}/{len(records)} raw JSON rows into {TARGET_TABLE} (batch_id={actual_batch_id})"
    )

  return total_inserted


if __name__ == "__main__":
  from extract import generate_raw_orders

  batch_id = uuid.uuid4().hex[:8]
  raw_records = generate_raw_orders(num_records=15000)
  load_raw_json_to_bronze(records=raw_records, batch_id=batch_id)