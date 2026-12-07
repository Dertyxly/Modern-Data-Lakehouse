from dagster import Definitions, load_assets_from_modules
from dagster_dbt import DbtCliResource

from dagster_etl import assets, assets_maintenance
from dagster_etl.jobs import maintenance_job
from dagster_etl.schedules import maintenance_schedule

all_assets = load_assets_from_modules([assets, assets_maintenance])

defs = Definitions(
    assets=all_assets,
    resources={
        "dbt": DbtCliResource(
            project_dir=str(assets.DBT_PROJECT_DIR),
            profiles_dir=str(assets.DBT_PROJECT_DIR),
        ),
    },
    jobs=[maintenance_job],
    schedules=[maintenance_schedule],
)