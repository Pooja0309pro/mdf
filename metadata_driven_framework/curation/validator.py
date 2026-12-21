class ContractValidator:
    """Structural and framework-specific checks; not full ODCS conformance."""

    SUPPORTED_WRITE_MODES = {"overwrite", "append", "merge"}

    def validate(self, config):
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
            if not column.name:
                errors.append("A target column has no name.")
            if not column.physical_type:
                errors.append(
                    f"physicalType is missing for column '{column.name}'."
                )
            if not column.transform_logic:
                errors.append(
                    f"transformLogic is missing for column '{column.name}'."
                )

        mode = (config.target.write_mode or "overwrite").lower()
        if mode not in self.SUPPORTED_WRITE_MODES:
            errors.append(f"Unsupported write mode: {mode}")

        if mode == "merge" and not config.target.merge_keys:
            errors.append("mergeKeys are required for merge write mode.")

        if errors:
            raise ValueError(
                "Contract validation failed:\n- " + "\n- ".join(errors)
            )

        return True
