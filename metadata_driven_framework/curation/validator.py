from .models import AUDIT_COLUMN_NAMES, RESCUED_DATA_SOURCE_COLUMN


class ContractValidator:
    SUPPORTED_WRITE_MODES = {"overwrite", "append", "merge"}

    def validate(self, config, require_transform_logic=True):
        errors = []
        if not config.contract_id:
            errors.append("Contract id is required.")
        if not config.target.name:
            errors.append("Target table name is required.")
        if not config.columns:
            errors.append("At least one target column is required.")

        names = [c.name.lower() for c in config.columns]
        if len(names) != len(set(names)):
            errors.append("Duplicate target column names found.")

        for column in config.columns:
            if not column.physical_type:
                errors.append(
                    f"physicalType is missing for column '{column.name}'."
                )
            if require_transform_logic and not column.transform_logic:
                errors.append(
                    f"transformLogic is missing for column '{column.name}'."
                )

        mode = (config.target.write_mode or "overwrite").lower()
        if mode not in self.SUPPORTED_WRITE_MODES:
            errors.append(f"Unsupported write mode: {mode}")
        if mode == "merge" and not config.target.merge_keys:
            errors.append("mergeKeys are required for merge mode.")

        if errors:
            raise ValueError("Contract validation failed:\n- " + "\n- ".join(errors))
        return True

    def validate_ingestion(self, config):
        if config.ingestion is None:
            raise ValueError("No ingestion configuration found.")

        cfg = config.ingestion
        errors = []
        if cfg.mode not in {"autoloader", "batch"}:
            errors.append("ingestion.mode must be autoloader or batch.")
        if not cfg.source_path:
            errors.append("ingestion.sourcePath is required.")
        if not cfg.source_format:
            errors.append("ingestion.sourceFormat is required.")

        if not config.columns:
            errors.append("ODCS target columns are required for ingestion.")
        for column in config.columns:
            if not column.physical_type:
                errors.append(
                    f"physicalType is required for ingestion column '{column.name}'."
                )

        # Audit columns are added by the framework and must not be declared
        # (case-insensitive) as ODCS contract columns.
        reserved = {
            name.casefold()
            for name in (*AUDIT_COLUMN_NAMES, RESCUED_DATA_SOURCE_COLUMN)
        }
        clashes = [
            column.name for column in config.columns
            if column.name.strip().casefold() in reserved
        ]
        if clashes:
            errors.append(
                "Contract columns use names reserved for framework audit "
                f"columns: {clashes}."
            )

        # CSV ingestion is header-based. The header must be present so the
        # framework can validate the ODCS column order before selecting fields.
        if (cfg.source_format or "").lower() == "csv":
            header_value = cfg.read_options.get("header", True)
            header_enabled = str(header_value).strip().lower() in {
                "true", "1", "yes"
            }
            if not header_enabled:
                errors.append(
                    "CSV ingestion requires readOptions.header=true so the "
                    "source columns can be checked against ODCS."
                )

        if errors:
            raise ValueError("Ingestion validation failed:\n- " + "\n- ".join(errors))
        return True
