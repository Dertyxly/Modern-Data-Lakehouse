from pathlib import Path
import uuid

from dagster import AssetExecutionContext, AssetKey, asset
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, dbt_assets

from etl.extract import generate_raw_orders
from etl.load import load_raw_json_to_bronze

DBT_PROJECT_DIR = Path(__file__).resolve().parent.parent / "dbt"
DBT_MANIFEST_PATH = DBT_PROJECT_DIR / "target" / "manifest.json"


@asset(
    group_name="orders",
    description="Генерирует список сырых записей о заказах (JSON-структура).",
)
def raw_order_records(context: AssetExecutionContext) -> list[dict]:
  records = generate_raw_orders(num_records=15000)
  context.log.info(f"Generated {len(records)} raw order records")
  return records


@asset(
    key=AssetKey(["bronze", "br_orders"]),
    group_name="orders",
    description="Загружает нераспакованные JSON-записи в таблицу iceberg.bronze.br_orders",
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


class CustomDbtTranslator(DagsterDbtTranslator):
  def get_group_name(self, dbt_resource_props: dict) -> str | None:
    return "orders"

@dbt_assets(manifest=DBT_MANIFEST_PATH,
            dagster_dbt_translator=CustomDbtTranslator()
)
def orders_dbt_assets(context: AssetExecutionContext, dbt: DbtCliResource):
  yield from dbt.cli(["build"], context=context).stream()
