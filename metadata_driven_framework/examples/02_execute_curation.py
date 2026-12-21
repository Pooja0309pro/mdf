# Databricks notebook cell example
from odcs_curation import ODCSParser, CurationOrchestrator

contract_path = "/Volumes/<catalog>/<schema>/<volume>/customer.yaml"

config = ODCSParser().load_file(contract_path)

# Explicit source resolution: map ODCS source reference to physical table.
# Replace these values with the client's agreed source metadata convention.
source_table_map = {
    "customer_source": "<catalog>.<bronze_schema>.<customer_table>"
}

source_dataframes = {
    source_ref: spark.table(physical_table)
    for source_ref, physical_table in source_table_map.items()
}

engine = CurationOrchestrator(spark)
curated_df = engine.execute(config, source_dataframes)

display(curated_df)
