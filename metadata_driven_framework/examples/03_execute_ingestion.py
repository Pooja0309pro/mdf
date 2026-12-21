from odcs_curation import ODCSParser, IngestionOrchestrator

contract_path = (
    "/Volumes/<catalog>/<schema>/<volume>/customer_ingestion_contract.yaml"
)
config = ODCSParser().load_file(contract_path)

# Optional: override the default state root inferred from the source catalog.
# The schema and volume must already exist and be writable by this identity.
# state_root = "/Volumes/<catalog>/_system/autoloader_state"

query = IngestionOrchestrator(spark).execute(config)

# Auto Loader returns a StreamingQuery. For availableNow, wait until it ends.
if hasattr(query, "awaitTermination"):
    query.awaitTermination()
