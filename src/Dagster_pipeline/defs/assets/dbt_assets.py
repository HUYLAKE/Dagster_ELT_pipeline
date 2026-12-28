from pathlib import Path

import dagster as dg

from dagster_dbt import (
    DbtProject,
    DbtCliResource,
    dbt_assets,
    DagsterDbtTranslator,
)
from Dagster_pipeline.defs.translators.dbt_translator import EcommerceDbtTranslator

DBT_PROJECT_DIR = (
    Path(__file__).resolve().parents[4] / "ecommerce_analytic"
)

DBT_PROFILES_DIR = Path.home() / ".dbt"


dbt_project = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_PROFILES_DIR,
)

dbt_project.prepare_if_dev()



@dbt_assets(
    manifest=dbt_project.manifest_path,
    dagster_dbt_translator=EcommerceDbtTranslator(),
)
def ecommerce_dbt_assets(
    context: dg.AssetExecutionContext,
    dbt: DbtCliResource,
):
    yield from dbt.cli(
        ["build"],
        context=context,
    ).stream()