import yaml

from .models import (
    ColumnConfig, SourceConfig, TableConfig, TargetConfig
)


def _custom_properties_to_dict(items):
    """Convert ODCS customProperties list into a dictionary."""
    result = {}
    for item in items or []:
        if isinstance(item, dict) and item.get("property") is not None:
            result[item["property"]] = item.get("value")
    return result


class ODCSParser:
    """
    Reads an ODCS YAML contract and normalizes its single schema object.

    This is a framework adapter, not a complete implementation of every
    ODCS specification rule. Preserve raw_contract/raw column definitions
    so additional ODCS fields are not lost.
    """

    def load_file(self, file_path):
        with open(file_path, "r", encoding="utf-8") as stream:
            contract = yaml.safe_load(stream)
        if not isinstance(contract, dict):
            raise ValueError("ODCS YAML must contain a top-level mapping.")
        return self.parse_dict(contract)

    def parse_dict(self, contract):
        self._check_one_target_table(contract)

        table = contract["schema"][0]
        table_custom = _custom_properties_to_dict(
            table.get("customProperties")
        )

        target = TargetConfig(
            name=table["name"],
            physical_name=table.get("physicalName"),
            catalog=table_custom.get("catalog"),
            schema=table_custom.get("schema"),
            write_mode=table_custom.get("writeMode", "overwrite"),
            merge_keys=table_custom.get("mergeKeys", []) or []
        )

        columns = []
        for prop in table.get("properties", []) or []:
            columns.append(
                ColumnConfig(
                    name=prop["name"],
                    logical_type=prop.get("logicalType"),
                    physical_type=prop.get("physicalType"),
                    description=prop.get("description"),
                    required=bool(prop.get("required", False)),
                    primary_key=bool(prop.get("primaryKey", False)),
                    transform_logic=prop.get("transformLogic"),
                    transform_sources=prop.get(
                        "transformSourceObjects", []
                    ) or [],
                    quality=prop.get("quality", []) or [],
                    raw=prop
                )
            )

        # Source resolution is deliberately not guessed from transformLogic.
        # transformSourceObjects are retained as source references.
        source_names = []
        for col in columns:
            for source_name in col.transform_sources:
                if source_name not in source_names:
                    source_names.append(source_name)

        sources = [
            SourceConfig(name=name)
            for name in source_names
        ]

        return TableConfig(
            contract_id=contract["id"],
            contract_name=contract.get("name"),
            contract_version=str(contract.get("version", "")),
            api_version=str(contract.get("apiVersion", "")),
            status=contract.get("status"),
            target=target,
            sources=sources,
            columns=columns,
            relationships=table.get("relationships", []) or [],
            quality_rules=table.get("quality", []) or [],
            custom_properties=table_custom,
            raw_contract=contract
        )

    @staticmethod
    def _check_one_target_table(contract):
        if contract.get("kind") != "DataContract":
            raise ValueError("Expected kind: DataContract.")

        schema = contract.get("schema")
        if not isinstance(schema, list) or len(schema) != 1:
            raise ValueError(
                "Framework rule: one ODCS contract must contain "
                "exactly one target table in schema."
            )

        if not isinstance(schema[0], dict):
            raise ValueError("The schema entry must be an object.")

        if not schema[0].get("name"):
            raise ValueError("Target table name is missing.")

        if not schema[0].get("properties"):
            raise ValueError("Target table properties are missing.")
