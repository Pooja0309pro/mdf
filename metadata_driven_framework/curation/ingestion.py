from dataclasses import replace
from .state_paths import AutoLoaderStatePathResolver


class IngestionReader:
    """Reads files using batch Spark or Databricks Auto Loader."""

    def __init__(self, spark):
        self.spark = spark

    def read(self, cfg, target_name=None, state_root=None):
        if not cfg.source_path:
            raise ValueError("ingestion.sourcePath is required.")
        if not cfg.source_format:
            raise ValueError("ingestion.sourceFormat is required.")

        if cfg.mode == "batch":
            return (
                self.spark.read
                .format(cfg.source_format)
                .options(**cfg.read_options)
                .load(cfg.source_path)
            )

        if cfg.mode != "autoloader":
            raise ValueError(
                f"Unsupported ingestion mode: {cfg.mode}"
            )

        if not target_name:
            raise ValueError("target_name is required for Auto Loader state isolation.")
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

        if cfg.schema_evolution_mode:
            reader = reader.option(
                "cloudFiles.schemaEvolutionMode",
                cfg.schema_evolution_mode
            )

        for key, value in cfg.autoloader_options.items():
            reader = reader.option(key, value)

        for key, value in cfg.read_options.items():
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

    def execute(self, config):
        from .validator import ContractValidator
        ContractValidator().validate_ingestion(config)

        cfg = config.ingestion

        if cfg.mode == "batch":
            df = self.reader.read(cfg)
            self.writer.write_batch(
                df, config.target, mode=config.target.write_mode or "append"
            )
            return df

        df = self.reader.read(
            cfg,
            target_name=config.target.full_name,
            state_root=self.state_root,
        )
        return self.writer.write_stream(
            df, config.target, cfg, state_root=self.state_root
        )
