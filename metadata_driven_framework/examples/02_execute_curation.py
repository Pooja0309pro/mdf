from odcs_curation import ODCSParser, CurationOrchestrator

config = ODCSParser().load_file(contract_path)
source_dataframes = {
    "customer_source": spark.table("<catalog>.<bronze_schema>.<source_table>")
}
result = CurationOrchestrator(spark).execute(config, source_dataframes)
display(result)
