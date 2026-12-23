from .state_paths import AutoLoaderStatePathResolver


class IngestionReader:
    """Reads files using batch Spark or Databricks Auto Loader."""

    def __init__(self, spark):
        self.spark = spark

    @staticmethod
    def _read_options(cfg):
        options = dict(cfg.read_options or {})
        if (cfg.source_format or "").lower() == "csv":
            # CSV headers are required for ODCS column-order validation.
            options.setdefault("header", "true")
            options.setdefault("inferSchema", "false")
        return options

    def read(self, cfg, target_name=None, state_root=None):
        if not cfg.source_path:
            raise ValueError("ingestion.sourcePath is required.")
        if not cfg.source_format:
            raise ValueError("ingestion.sourceFormat is required.")

        read_options = self._read_options(cfg)

        if cfg.mode == "batch":
            return (
                self.spark.read
                .format(cfg.source_format)
                .options(**read_options)
                .load(cfg.source_path)
            )

        if cfg.mode != "autoloader":
            raise ValueError(f"Unsupported ingestion mode: {cfg.mode}")

        if not target_name:
            raise ValueError(
                "target_name is required for Auto Loader state isolation."
            )
        state_paths = AutoLoaderStatePathResolver.resolve(
            cfg.source_path, target_name, state_root=state_root
        )

        reader = (
            self.spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", cfg.source_format)
            .option(
                "cloudFiles.schemaLocation",
                state_paths["schema_location"]
            )
        )

        schema_evolution_mode = cfg.schema_evolution_mode
        if (cfg.source_format or "").lower() == "csv" and not schema_evolution_mode:
            # Keep newly encountered columns out of the evolving Auto Loader
            # schema. They are ignored when the ODCS projection is applied.
            schema_evolution_mode = "rescue"

        if schema_evolution_mode:
            reader = reader.option(
                "cloudFiles.schemaEvolutionMode", schema_evolution_mode
            )

        for key, value in cfg.autoloader_options.items():
            reader = reader.option(key, value)

        for key, value in read_options.items():
            reader = reader.option(key, value)

        return reader.load(cfg.source_path)


class BronzeIngestionWriter:
    def __init__(self, spark):
        self.spark = spark

    def write_batch(self, df, target, mode="append"):
        if mode not in {"append", "overwrite"}:
            raise ValueError("Batch ingestion supports append or overwrite.")
        (df.write.format("delta").mode(mode).saveAsTable(target.full_name))

    def write_stream(self, df, target, cfg, state_root=None):
        state_paths = AutoLoaderStatePathResolver.resolve(
            cfg.source_path, target.full_name, state_root=state_root
        )

        writer = (
            df.writeStream
            .format("delta")
            .outputMode(cfg.output_mode)
            .option(
                "checkpointLocation",
                state_paths["checkpoint_location"]
            )
        )
        if cfg.trigger_available_now:
            writer = writer.trigger(availableNow=True)
        return writer.toTable(target.full_name)


class IngestionOrchestrator:
    """One ODCS contract -> one Bronze target ingestion execution."""

    def __init__(self, spark, state_root=None):
        self.spark = spark
        self.state_root = state_root
        self.reader = IngestionReader(spark)
        self.writer = BronzeIngestionWriter(spark)

    @staticmethod
    def _apply_odcs_schema(df, config, source_format):
        """Align CSV fields to ODCS by header name and apply ODCS types.

        CSV column order is not significant. Matching is case-insensitive,
        while output names and order follow the ODCS contract. A missing
        sourceColumnRequired column fails; any other missing contract column
        is added as a typed NULL. This is independent of the nullable
        attribute, which describes whether values may be NULL. Unmapped CSV
        columns are ignored. Non-CSV formats use exact-name matching.
        """
        from pyspark.sql import functions as F

        expected_columns = config.columns
        actual = list(df.columns)
        source_is_csv = (source_format or "").lower() == "csv"

        if source_is_csv:
            # Build a case-insensitive index while detecting ambiguous headers.
            actual_by_normalized_name = {}
            for actual_name in actual:
                normalized = actual_name.strip().casefold()
                if normalized in actual_by_normalized_name:
                    raise ValueError(
                        "CSV contains duplicate or case-ambiguous column "
                        f"headers: '{actual_by_normalized_name[normalized]}' "
                        f"and '{actual_name}'."
                    )
                actual_by_normalized_name[normalized] = actual_name

            expressions = []

            for column in expected_columns:
                expected_name = column.name
                normalized_expected_name = expected_name.strip().casefold()
                actual_name = actual_by_normalized_name.get(
                    normalized_expected_name
                )

                if actual_name is None:
                    if column.source_column_required:
                        raise ValueError(
                            f"Required source column '{expected_name}' is "
                            "missing from the CSV header."
                        )
                    expressions.append(
                        F.lit(None)
                        .cast(column.physical_type)
                        .alias(expected_name)
                    )
                    continue

                escaped_actual_name = actual_name.replace("`", "``")
                expressions.append(
                    F.col(f"`{escaped_actual_name}`")
                    .cast(column.physical_type)
                    .alias(expected_name)
                )

            # Select only ODCS fields. Unknown CSV columns are intentionally
            # ignored, regardless of where they occur in the source header.
            return df.select(*expressions)

        actual_set = set(actual)
        missing = [
            column.name for column in expected_columns
            if column.source_column_required and column.name not in actual_set
        ]
        if missing:
            raise ValueError(
                f"Source data is missing required source columns: {missing}."
            )

        expressions = []
        for column in expected_columns:
            if column.name in actual_set:
                expressions.append(
                    F.col(f"`{column.name.replace('`', '``')}`")
                    .cast(column.physical_type)
                    .alias(column.name)
                )
            else:
                expressions.append(
                    F.lit(None).cast(column.physical_type).alias(column.name)
                )
        return df.select(*expressions)

    def execute(self, config):
        from .validator import ContractValidator
        ContractValidator().validate_ingestion(config)

        cfg = config.ingestion

        if cfg.mode == "batch":
            df = self.reader.read(cfg)
            df = self._apply_odcs_schema(df, config, cfg.source_format)
            self.writer.write_batch(
                df, config.target, mode=config.target.write_mode or "append"
            )
            return df

        df = self.reader.read(
            cfg,
            target_name=config.target.full_name,
            state_root=self.state_root,
        )
        df = self._apply_odcs_schema(df, config, cfg.source_format)
        return self.writer.write_stream(
            df, config.target, cfg, state_root=self.state_root
        )
