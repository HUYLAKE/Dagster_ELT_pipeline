
from pathlib import Path

import dagster as dg
from dagster import definitions, load_from_defs_folder
from dagster_dlt import DagsterDltResource
from dagster_dbt import DbtCliResource

from Dagster_pipeline.defs.assets.dbt_assets import dbt_project


# Load assets từ defs folder
loaded_defs = load_from_defs_folder(
    path_within_project=Path(__file__).parent / "defs"
)


# Job chạy toàn bộ assets
ecommerce_daily_job = dg.define_asset_job(
    name="ecommerce_daily_job",
    selection=dg.AssetSelection.all(),
)


# Schedule chạy mỗi ngày lúc 11:00 giờ Việt Nam
ecommerce_daily_schedule = dg.ScheduleDefinition(
    job=ecommerce_daily_job,
    cron_schedule="0 11 * * *",
    execution_timezone="Asia/Ho_Chi_Minh",
)


@definitions
def defs():
    return dg.Definitions.merge(
        loaded_defs,
        dg.Definitions(
            resources={
                "dlt": DagsterDltResource(),
                "dbt": DbtCliResource(
                    project_dir=dbt_project,
                ),
            },
            jobs=[
                ecommerce_daily_job,
            ],
            schedules=[
                ecommerce_daily_schedule,
            ],
        ),
    )
