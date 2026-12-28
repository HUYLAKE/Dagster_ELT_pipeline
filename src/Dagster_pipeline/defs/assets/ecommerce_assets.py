
import dagster as dg
import dlt

from dagster_dlt import DagsterDltResource, dlt_assets

from Dagster_pipeline.defs.source.ecommerce import ecommerce_source


@dlt_assets(
    dlt_source=ecommerce_source(
        num_customers=200,
        min_orders=500,
        max_orders=1500,
    ),
    dlt_pipeline=dlt.pipeline(
        pipeline_name="ecommerce_mysql",
        destination="sqlalchemy",
        dataset_name="ecommerce",
    ),
    group_name="ingestion",
)
def ecommerce_dlt_assets(
    context: dg.AssetExecutionContext,
    dlt: DagsterDltResource,
):
    yield from dlt.run(context=context)
