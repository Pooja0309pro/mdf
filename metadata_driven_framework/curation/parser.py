import yaml
from .models import (
    ColumnConfig, IngestionConfig, SourceConfig, TableConfig, TargetConfig
)


def custom_properties_to_dict(items):
    result = {}
    for item in items or []:
        if isinstance(item, dict) and item.get("property") is not None:
            result[item["property"]] = item.get("value")
    return result


class ODCSParser:
    """ODCS YAML adapter with the framework rule: exactly one target table."""

    def load_file(self, file_path):
        with open(file_path, "r", encoding="utf-8") as stream:
            contract = yaml.safe_load(stream)
        if not isinstance(contract, dict):
            raise ValueError("ODCS YAML must contain a top-level mapping.")
        return self.parse_dict(contract)

    def parse_dict(self, contract):
        self._validate_one_target(contract)
        table = contract["schema"][0]
        custom = custom_properties_to_dict(table.get("customProperties"))

        ingestion_raw = custom.get("ingestion") or {}
        if not isinstance(ingestion_raw, dict):
            raise ValueError(
                "customProperties.ingestion must have an object value."
            )

        ingestion = None
        if ingestion_raw:
            ingestion = IngestionConfig(
                mode=ingestion_raw.get("mode", "autoloader"),
                source_path=ingestion_raw.get("sourcePath"),
                source_format=ingestion_raw.get("sourceFormat"),
                schema_evolution_mode=ingestion_raw.get("schemaEvolutionMode"),
                output_mode=ingestion_raw.get("outputMode", "append"),
                trigger_available_now=bool(
                    ingestion_raw.get("triggerAvailableNow", False)
                ),
                read_options=ingestion_raw.get("readOptions", {}) or {},
                autoloader_options=ingestion_raw.get("autoloaderOptions", {}) or {}
            )

        columns = []
        for prop in table.get("properties", []) or []:
            columns.append(ColumnConfig(
                name=prop["name"],
                logical_type=prop.get("logicalType"),
                physical_type=prop.get("physicalType"),
                description=prop.get("description"),
                # sourceColumnRequired controls source-file column presence;
                # nullable independently controls whether values may be NULL.
                # Fall back to legacy required for backward compatibility.
                source_column_required=bool(
                    prop.get("sourceColumnRequired", prop.get("required", False))
                ),
                nullable=(
                    bool(prop["nullable"]) if "nullable" in prop else None
                ),
                primary_key=bool(prop.get("primaryKey", False)),
                transform_logic=prop.get("transformLogic"),
                transform_sources=prop.get("transformSourceObjects", []) or [],
                quality=prop.get("quality", []) or [],
                raw=prop
            ))

        source_names = []
        for col in columns:
            for name in col.transform_sources:
                if name not in source_names:
                    source_names.append(name)

        target = TargetConfig(
            name=table["name"],
            physical_name=table.get("physicalName"),
            catalog=custom.get("catalog"),
            schema=custom.get("schema"),
            write_mode=custom.get("writeMode", "overwrite"),
            merge_keys=custom.get("mergeKeys", []) or []
        )

        return TableConfig(
            contract_id=contract["id"],
            contract_name=contract.get("name"),
            contract_version=str(contract.get("version", "")),
            api_version=str(contract.get("apiVersion", "")),
            status=contract.get("status"),
            target=target,
            sources=[SourceConfig(name=n) for n in source_names],
            columns=columns,
            relationships=table.get("relationships", []) or [],
            quality_rules=table.get("quality", []) or [],
            custom_properties=custom,
            raw_contract=contract,
            ingestion=ingestion
        )

    @staticmethod
    def _validate_one_target(contract):
        if contract.get("kind") != "DataContract":
            raise ValueError("Expected kind: DataContract.")
        schema = contract.get("schema")
        if not isinstance(schema, list) or len(schema) != 1:
            raise ValueError(
                "Framework rule: one ODCS contract must contain exactly "
                "one target table in schema."
            )
        if not isinstance(schema[0], dict) or not schema[0].get("name"):
            raise ValueError("Target table definition/name is missing.")
        if not schema[0].get("properties"):
            raise ValueError("Target table properties are missing.")
