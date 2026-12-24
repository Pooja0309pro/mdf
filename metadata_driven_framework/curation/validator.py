import re

from .models import AUDIT_COLUMN_NAMES, RESCUED_DATA_SOURCE_COLUMN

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
