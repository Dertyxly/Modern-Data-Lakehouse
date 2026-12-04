import uuid

from dagster import AssetExecutionContext, asset

from etl.extract import generate_raw_orders
from etl.load import load_raw_json_to_bronze


@asset(
    group_name="orders",
    description="Генерирует список сырых записей о заказах (JSON-структура).",
)
def raw_order_records(context: AssetExecutionContext) -> list[dict]:
  records = generate_raw_orders(num_records=15000)
  context.log.info(f"Generated {len(records)} raw order records")
  return records


@asset(
    group_name="orders",
    description=(
        "Загружает нераспакованные JSON-записи в таблицу iceberg.orders.bronze."
    ),
)
def iceberg_orders_bronze(
    context: AssetExecutionContext,
    raw_order_records: list[dict],
) -> int:
  # Берём run_id запуска Dagster (или его срез), чтобы удобно связывать прогон с _batch_id
  batch_id = context.run_id[:8] if context.run_id else uuid.uuid4().hex[:8]
  inserted_count = load_raw_json_to_bronze(
      records=raw_order_records,
      batch_id=batch_id,
  )
  context.log.info(
      f"Loaded {inserted_count} rows into iceberg.orders.bronze"
      f" (batch_id={batch_id})"
  )
  return inserted_count