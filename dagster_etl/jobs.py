from dagster import AssetSelection, define_asset_job

maintenance_job = define_asset_job(
    name="maintenance_job",
    selection=AssetSelection.groups("maintenance"),
    description=(
        "Регламентная джоба обслуживания Iceberg-таблиц: optimize,"
        " expire_snapshots, remove_orphan_files."
    ),
)