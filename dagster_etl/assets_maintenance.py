import os
import time
from dagster import AssetExecutionContext, AssetKey, asset
import trino

MAINTENANCE_TABLES = [
    "iceberg.silver.slv_orders",
    "iceberg.gold.gld_orders_daily",
    "iceberg.gold.gld_orders_rolling_metrics",
    "iceberg.gold.gld_user_cohorts",
]


def _get_trino_connection():
  return trino.dbapi.connect(
      host=os.getenv("TRINO_HOST"),
      port=int(os.getenv("TRINO_PORT")),
      user=os.getenv("TRINO_USER"),
      catalog=os.getenv("TRINO_CATALOG"),
  )


def _exec_trino(
    context: AssetExecutionContext, table: str, operation: str, sql: str
) -> None:
  started_at = time.perf_counter()
  context.log.info(
      f"[{operation}] Старт для таблицы {table} | SQL: {sql}"
  )

  with _get_trino_connection() as conn:
    cur = conn.cursor()
    cur.execute(sql)
    rows = cur.fetchall()

  elapsed_sec = time.perf_counter() - started_at
  result_preview = rows if rows else "нет возвращённых строк"
  context.log.info(
      f"[{operation}] Завершено для {table} за {elapsed_sec:.2f}s | Результат:"
      f" {result_preview}"
  )


@asset(
    group_name="maintenance",
    deps=[
        AssetKey(["silver", "slv_orders"]),
        AssetKey(["gold", "gld_orders_daily"]),
        AssetKey(["gold", "gld_orders_rolling_metrics"]),
        AssetKey(["gold", "gld_user_cohorts"]),
    ],
    description=(
        "Сжимает мелкие Parquet-файлы в ключевых таблицах silver и gold через"
        " Iceberg optimize."
    ),
)
def iceberg_optimize_tables(context: AssetExecutionContext) -> None:
  context.log.info(
      f"Запуск компакции для {len(MAINTENANCE_TABLES)} таблиц:"
      f" {', '.join(MAINTENANCE_TABLES)}"
  )
  for table in MAINTENANCE_TABLES:
    _exec_trino(
        context=context,
        table=table,
        operation="OPTIMIZE",
        sql=f"ALTER TABLE {table} EXECUTE optimize",
    )
  context.log.info("Компакция для всех целевых таблиц завершена.")


@asset(
    group_name="maintenance",
    deps=[AssetKey(["iceberg_optimize_tables"])],
    description=(
        "Удаляет старые снапшоты старше 7 дней в таблицах silver и gold."
    ),
)
def iceberg_expire_snapshots(context: AssetExecutionContext) -> None:
  retention = "7d"
  context.log.info(
      f"Запуск очистки снапшотов (retention={retention}) для"
      f" {len(MAINTENANCE_TABLES)} таблиц."
  )
  for table in MAINTENANCE_TABLES:
    _exec_trino(
        context=context,
        table=table,
        operation="EXPIRE_SNAPSHOTS",
        sql=(
            f"ALTER TABLE {table} EXECUTE"
            f" expire_snapshots(retention_threshold => '{retention}')"
        ),
    )
  context.log.info("Очистка старых снапшотов завершена.")


@asset(
    group_name="maintenance",
    deps=[AssetKey(["iceberg_expire_snapshots"])],
    description=(
        "Удаляет неиспользуемые orphan-файлы старше 7 дней в таблицах silver и"
        " gold."
    ),
)
def iceberg_remove_orphan_files(context: AssetExecutionContext) -> None:
  retention = "7d"
  context.log.info(
      f"Запуск очистки orphan-файлов (retention={retention}) для"
      f" {len(MAINTENANCE_TABLES)} таблиц."
  )
  for table in MAINTENANCE_TABLES:
    _exec_trino(
        context=context,
        table=table,
        operation="REMOVE_ORPHAN_FILES",
        sql=(
            f"ALTER TABLE {table} EXECUTE"
            f" remove_orphan_files(retention_threshold => '{retention}')"
        ),
    )
  context.log.info("Очистка orphan-файлов завершена.")
