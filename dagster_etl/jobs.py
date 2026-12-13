from dagster import AssetSelection, define_asset_job

orders_job = define_asset_job(
    name="orders_job",
    selection=AssetSelection.groups("orders"),
    description=(
        "Основная джоба создания, прогона данных по слоям."
    )
)

maintenance_job = define_asset_job(
    name="maintenance_job",
    selection=AssetSelection.groups("maintenance"),
    description=(
        "Регламентная джоба обслуживания Iceberg-таблиц: optimize,"
        " expire_snapshots, remove_orphan_files."
    ),
)
