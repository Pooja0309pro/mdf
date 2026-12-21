# Databricks notebook cell example
from odcs_curation import ODCSParser, ContractValidator

contract_path = "/Volumes/<catalog>/<schema>/<volume>/customer.yaml"

parser = ODCSParser()
table_config = parser.load_file(contract_path)

validator = ContractValidator()
validator.validate(table_config)

print("Contract:", table_config.contract_id)
print("Target:", table_config.target.full_name)
print("Columns:", [c.name for c in table_config.columns])
