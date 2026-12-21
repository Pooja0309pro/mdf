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
        """Validate CSV header order and project/cast to the ODCS schema.

        The first N CSV columns must exactly match the N ODCS columns in
        order. Additional trailing CSV columns are ignored. This deliberately
        does not attempt to reorder source fields.
        """
        expected = [column.name for column in config.columns]
        actual = list(df.columns)

        if (source_format or "").lower() == "csv":
            if len(actual) < len(expected):
                missing = expected[len(actual):]
                raise ValueError(
                    "CSV header has fewer columns than the ODCS schema. "
                    f"Missing trailing ODCS columns: {missing}."
                )

            actual_prefix = actual[:len(expected)]
            if actual_prefix != expected:
                mismatch = next(
                    (i for i, (source, target) in enumerate(
                        zip(actual_prefix, expected)
                    ) if source != target),
                    None,
                )
                if mismatch is not None:
                    raise ValueError(
                        "CSV column order does not match ODCS. "
                        f"At position {mismatch + 1}, CSV has "
                        f"'{actual_prefix[mismatch]}' but ODCS expects "
                        f"'{expected[mismatch]}'."
                    )
                raise ValueError(
                    "CSV header does not match the ODCS column order."
                )

        # Select only ODCS columns (thereby dropping any extra trailing CSV
        # columns) and apply the physical data types from the contract.
        from pyspark.sql import functions as F

        return df.select(*[
            F.col(f"`{column.name.replace('`', '``')}`")
            .cast(column.physical_type)
            .alias(column.name)
            for column in config.columns
        ])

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
