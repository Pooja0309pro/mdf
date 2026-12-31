import re

from .models import (
    AUDIT_COLUMN_NAMES, AUDIT_COLUMN_TYPES, RESCUED_DATA_SOURCE_COLUMN
)

_LEGACY_AUDIT_PROPERTY_ERROR = (
    "Table-level customProperties 'auditColumns' is not supported; declare "
    "audit columns at the end of 'properties' with auditColumn: true."
)

_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE_NAME = re.compile(
    r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$"
)


class ContractValidator:
    SUPPORTED_WRITE_MODES = {"overwrite", "append", "merge"}
    SUPPORTED_STEP_TYPES = {"filter", "join", "deduplicate"}
    SUPPORTED_JOIN_TYPES = {"inner", "left"}

    @staticmethod
    def _as_list(value):
        if value is None:
            return []
        return value if isinstance(value, list) else [value]

    def _validate_transformations(self, config, errors):
        """Validate customProperties 'mdf.transformations' steps."""
        source_names = {s.name for s in config.sources}
        aliases = set()

        for index, step in enumerate(config.transformations or [], start=1):
            where = f"mdf.transformations step {index}"
            if not isinstance(step, dict):
                errors.append(f"{where} must be an object.")
                continue

            step_type = str(step.get("type", "")).strip().lower()
            if step_type not in self.SUPPORTED_STEP_TYPES:
                errors.append(
                    f"{where}: unsupported type '{step.get('type')}'. "
                    f"Supported: {sorted(self.SUPPORTED_STEP_TYPES)}."
                )
                continue

            if step_type == "filter":
                conditions = self._as_list(step.get("conditions"))
                if not conditions or not all(
                    isinstance(c, str) and c.strip() for c in conditions
                ):
                    errors.append(
                        f"{where} (filter): 'conditions' must be a non-empty "
                        "string or list of strings."
                    )

            elif step_type == "join":
                table = step.get("table")
                alias = step.get("alias")
                how = str(step.get("how", "inner")).strip().lower()
                if not isinstance(table, str) or not _TABLE_NAME.match(table):
                    errors.append(
                        f"{where} (join): 'table' must be a table name such "
                        "as catalog.schema.table."
                    )
                if not isinstance(alias, str) or not _IDENTIFIER.match(alias):
                    errors.append(
                        f"{where} (join): 'alias' must be a simple "
                        "identifier (letters, digits, underscore)."
                    )
                elif alias in aliases or alias in source_names:
                    errors.append(
                        f"{where} (join): alias '{alias}' is already used."
                    )
                else:
                    aliases.add(alias)
                if how not in self.SUPPORTED_JOIN_TYPES:
                    errors.append(
                        f"{where} (join): 'how' must be one of "
                        f"{sorted(self.SUPPORTED_JOIN_TYPES)}."
                    )
                on = step.get("on")
                if not isinstance(on, str) or not on.strip():
                    errors.append(
                        f"{where} (join): 'on' join condition is required."
                    )

            elif step_type == "deduplicate":
                keys = self._as_list(step.get("keys"))
                if not keys or not all(
                    isinstance(k, str) and k.strip() for k in keys
                ):
                    errors.append(
                        f"{where} (deduplicate): 'keys' must be a non-empty "
                        "list of column names."
                    )
                order_by = self._as_list(step.get("orderBy"))
                if not all(isinstance(o, str) and o.strip() for o in order_by):
                    errors.append(
                        f"{where} (deduplicate): 'orderBy' must be a string "
                        "or list of strings."
                    )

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

        self._validate_transformations(config, errors)

        # Audit columns belong to Bronze ingestion only; curation never adds
        # them, so reject them instead of silently ignoring them.
        if "auditColumns" in (config.custom_properties or {}):
            errors.append(_LEGACY_AUDIT_PROPERTY_ERROR)
        if config.audit_columns:
            errors.append(
                "Audit columns (auditColumn: true) apply to ingestion "
                "contracts only; remove them from the curation contract: "
                f"{config.audit_columns}."
            )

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

        if "auditColumns" in (config.custom_properties or {}):
            errors.append(_LEGACY_AUDIT_PROPERTY_ERROR)

        names = [c.name.strip().casefold() for c in config.columns]
        if len(names) != len(set(names)):
            errors.append("Duplicate column names found in properties.")

        # Audit columns are opt-in: declared as the last entries of
        # 'properties' and flagged auditColumn: true. Their values are
        # computed by the framework, so only supported names are allowed.
        reserved = {name.casefold() for name in AUDIT_COLUMN_NAMES}
        seen_audit = None
        for column in config.columns:
            normalized = column.name.strip().casefold()
            if column.audit_column:
                seen_audit = seen_audit or column.name
                expected_type = AUDIT_COLUMN_TYPES.get(column.name)
                if expected_type is None:
                    errors.append(
                        f"Unsupported audit column '{column.name}'. "
                        f"Supported: {list(AUDIT_COLUMN_NAMES)}."
                    )
                elif (column.physical_type or "").strip().upper() != expected_type:
                    errors.append(
                        f"Audit column '{column.name}' must have physicalType "
                        f"{expected_type} (got {column.physical_type})."
                    )
                if column.default_value is not None:
                    errors.append(
                        f"Audit column '{column.name}' cannot have a "
                        "defaultValue; its value is set by the framework."
                    )
                raw = column.raw or {}
                if column.name != "reporting_date" and (
                    "fileNameDatePattern" in raw or "fileNameDateFormat" in raw
                ):
                    errors.append(
                        "fileNameDatePattern / fileNameDateFormat apply only "
                        f"to reporting_date, not '{column.name}'."
                    )
                pattern = raw.get("fileNameDatePattern")
                if pattern is not None:
                    try:
                        re.compile(str(pattern))
                    except re.error as exc:
                        errors.append(
                            f"Invalid fileNameDatePattern for "
                            f"'{column.name}': {exc}."
                        )
                continue
            # defaultValue fills a column that is missing from the file, so
            # it contradicts sourceColumnRequired (missing would fail).
            if column.default_value is not None and column.source_column_required:
                errors.append(
                    f"Column '{column.name}' has a defaultValue but is "
                    "sourceColumnRequired: true; set sourceColumnRequired: "
                    "false so the default is used when the file lacks it."
                )
            raw = column.raw or {}
            if "fileNameDatePattern" in raw or "fileNameDateFormat" in raw:
                errors.append(
                    f"fileNameDatePattern / fileNameDateFormat apply only to "
                    f"the reporting_date audit column, not '{column.name}'."
                )
            if seen_audit:
                errors.append(
                    f"Source column '{column.name}' is listed after audit "
                    f"column '{seen_audit}'. Audit columns must be the last "
                    "entries of 'properties'."
                )
            if normalized in reserved:
                errors.append(
                    f"Column '{column.name}' uses an audit column name; mark "
                    "it auditColumn: true or rename it."
                )
            if normalized == RESCUED_DATA_SOURCE_COLUMN.casefold():
                errors.append(
                    f"Column name '{column.name}' is reserved for the "
                    "reader's rescued data column."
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
