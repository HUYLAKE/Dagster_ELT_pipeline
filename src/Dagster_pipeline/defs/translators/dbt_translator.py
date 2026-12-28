import dagster as dg
from dagster_dbt import DagsterDbtTranslator


class EcommerceDbtTranslator(DagsterDbtTranslator):

    def get_asset_key(self, dbt_resource_props):
        if dbt_resource_props["resource_type"] == "source":
            table_name = dbt_resource_props["name"]

            return dg.AssetKey(
                f"dlt_ecommerce_source_{table_name}"
            )

        return super().get_asset_key(dbt_resource_props)

    def get_group_name(self, dbt_resource_props):
        return "transformation"