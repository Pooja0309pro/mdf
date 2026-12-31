import re
import uuid

from .models import (
    REPORTING_DATE_DEFAULT_FORMAT, REPORTING_DATE_DEFAULT_PATTERN,
    RESCUED_DATA_SOURCE_COLUMN
)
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

    def read(self, cfg, target_name=None, state_root=None,
             capture_rescued_data=False):
        if not cfg.source_path:
            raise ValueError("ingestion.sourcePath is required.")
        if not cfg.source_format:
            raise ValueError("ingestion.sourceFormat is required.")

        read_options = self._read_options(cfg)

        if cfg.mode == "batch":
            batch_options = dict(read_options)
            if capture_rescued_data and (
                (cfg.source_format or "").lower() in {"csv", "json"}
            ):
                # Mirror Auto Loader: capture unparseable values instead of
                # silently dropping them. Populates the rescued_data column.
                batch_options.setdefault(
                    "rescuedDataColumn", RESCUED_DATA_SOURCE_COLUMN
                )
            return (
                self.spark.read
                .format(cfg.source_format)
                .options(**batch_options)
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
        # mergeSchema lets existing Bronze tables pick up the audit columns.
        (df.write.format("delta").mode(mode)
         .option("mergeSchema", "true")
         .saveAsTable(target.full_name))

    def write_stream(self, df, target, cfg, state_root=None):
        state_paths = AutoLoaderStatePathResolver.resolve(
            cfg.source_path, target.full_name, state_root=state_root
        )

        writer = (
            df.writeStream
            .format("delta")
            .outputMode(cfg.output_mode)
            # mergeSchema lets existing Bronze tables pick up audit columns.
            .option("mergeSchema", "true")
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
    def _audit_expressions(df, load_id, audit_columns, column_configs=None):
        """Technical audit columns appended after the ODCS columns.

        Only the names in audit_columns (properties flagged
        auditColumn: true) are returned, in that order. Empty -> no audit
        columns.

        - source_file_path / source_file_name: from the hidden file
          _metadata column (works for batch file reads and Auto Loader).
        - load_id: identifier of this ingestion execution.
        - reporting_date: date parsed from the file name using the column's
          fileNameDatePattern / fileNameDateFormat (defaults (\\d{8}) /
          yyyyMMdd). NULL when the name has no valid date.
          column_configs maps audit column name -> ColumnConfig.
        - source_file_size / source_file_modification_time: size in bytes
          and last-modified time of the source file, also from _metadata.
        - load_ts: time the row was processed into Bronze
          (current_timestamp(); per micro-batch for Auto Loader).
        - rescued_data: Spark/Auto Loader _rescued_data (values that did not
          match the read schema); NULL when the reader did not produce it.
        """
        from pyspark.sql import functions as F

        if not audit_columns:
            return []

        if RESCUED_DATA_SOURCE_COLUMN in df.columns:
            rescued = F.col(f"`{RESCUED_DATA_SOURCE_COLUMN}`")
        else:
            rescued = F.lit(None)

        def reporting_date():
            column = (column_configs or {}).get("reporting_date")
            raw = (column.raw if column else None) or {}
            pattern = raw.get("fileNameDatePattern") or REPORTING_DATE_DEFAULT_PATTERN
            fmt = raw.get("fileNameDateFormat") or REPORTING_DATE_DEFAULT_FORMAT
            group = 1 if re.compile(pattern).groups else 0
            text = F.regexp_extract(F.col("_metadata.file_name"), pattern, group)
            return F.try_to_timestamp(text, F.lit(fmt)).cast("date")

        available = {
            "source_file_path": lambda: F.col("_metadata.file_path"),
            "source_file_name": lambda: F.col("_metadata.file_name"),
            "source_file_size": lambda: F.col("_metadata.file_size"),
            "source_file_modification_time": lambda: F.col(
                "_metadata.file_modification_time"
            ),
            "reporting_date": reporting_date,
            "load_id": lambda: F.lit(load_id).cast("string"),
            "load_ts": lambda: F.current_timestamp(),
            "rescued_data": lambda: rescued.cast("string"),
        }
        return [available[name]().alias(name) for name in audit_columns]

    @staticmethod
    def _apply_odcs_schema(df, config, source_format, audit_expressions=None):
        """Align CSV fields to ODCS by header name and apply ODCS types.

        CSV column order is not significant. Matching is case-insensitive,
        while output names and order follow the ODCS contract. A missing
        sourceColumnRequired column fails; any other missing contract column
        gets its defaultValue (constant, cast to physicalType) or, without
        one, a typed NULL. When the column IS in the file, the file value is
        used as-is (defaultValue is not applied to empty cells). This is
        independent of the nullable attribute. Unmapped CSV columns are
        ignored. Non-CSV formats use exact-name matching.
        audit_expressions are appended after the ODCS columns.
        """
        from pyspark.sql import functions as F

        def missing_column(column):
            # Constant from defaultValue when declared, else typed NULL.
            return (
                F.lit(column.default_value)
                .cast(column.physical_type)
                .alias(column.name)
            )

        # Audit columns are computed by the framework, not read from source.
        expected_columns = config.source_columns
        actual = list(df.columns)
        source_is_csv = (source_format or "").lower() == "csv"
        audit_expressions = list(audit_expressions or [])

        if source_is_csv:
            # Build a case-insensitive index while detecting ambiguous headers.
            actual_by_normalized_name = {}
            for actual_name in actual:
                if actual_name == RESCUED_DATA_SOURCE_COLUMN:
                    # Reader-generated column, handled as an audit column.
                    continue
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
                    expressions.append(missing_column(column))
                    continue

                escaped_actual_name = actual_name.replace("`", "``")
                expressions.append(
                    F.col(f"`{escaped_actual_name}`")
                    .cast(column.physical_type)
                    .alias(expected_name)
                )

            # Select only ODCS fields. Unknown CSV columns are intentionally
            # ignored, regardless of where they occur in the source header.
            return df.select(*expressions, *audit_expressions)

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
                expressions.append(missing_column(column))
        return df.select(*expressions, *audit_expressions)

    def execute(self, config, load_id=None):
        """Run ingestion. load_id identifies this execution (e.g. the job
        run id); a UUID is generated when not supplied. The value used is
        available afterwards as self.last_load_id.
        """
        from .validator import ContractValidator
        ContractValidator().validate_ingestion(config)

        cfg = config.ingestion
        audit_columns = list(config.audit_columns or [])
        audit_configs = {c.name: c for c in config.columns if c.audit_column}
        load_id = str(load_id).strip() if load_id else ""
        load_id = load_id or str(uuid.uuid4())
        self.last_load_id = load_id

        if cfg.mode == "batch":
            df = self.reader.read(
                cfg, capture_rescued_data="rescued_data" in audit_columns
            )
            df = self._apply_odcs_schema(
                df, config, cfg.source_format,
                audit_expressions=self._audit_expressions(
                    df, load_id, audit_columns, audit_configs
                ),
            )
            self.writer.write_batch(
                df, config.target, mode=config.target.write_mode or "append"
            )
            return df

        df = self.reader.read(
            cfg,
            target_name=config.target.full_name,
            state_root=self.state_root,
        )
        df = self._apply_odcs_schema(
            df, config, cfg.source_format,
            audit_expressions=self._audit_expressions(
                df, load_id, audit_columns, audit_configs
            ),
        )
        return self.writer.write_stream(
            df, config.target, cfg, state_root=self.state_root
        )
