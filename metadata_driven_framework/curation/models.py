from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


# Technical audit columns the ingestion framework can populate in a Bronze
# table. They are opt-in: declare them as the LAST entries of the contract's
# `properties` list, each marked `auditColumn: true`. Values are computed by
# the framework, not read from the source file. Ingestion (Bronze) only:
# curation contracts must not declare audit columns.
# Name -> Spark type of the computed value (default physicalType).
AUDIT_COLUMN_TYPES = {
    "source_file_path": "STRING",
    "source_file_name": "STRING",
    "source_file_size": "BIGINT",
    "source_file_modification_time": "TIMESTAMP",
    "reporting_date": "DATE",
    "load_id": "STRING",
    "load_ts": "TIMESTAMP",
    "rescued_data": "STRING",
}
AUDIT_COLUMN_NAMES = tuple(AUDIT_COLUMN_TYPES)

# reporting_date: date parsed from the source file name. Optional property
# attributes fileNameDatePattern (regex; group 1 if present, else the whole
# match) and fileNameDateFormat (Spark datetime pattern) override these.
REPORTING_DATE_DEFAULT_PATTERN = r"(\d{8})"
REPORTING_DATE_DEFAULT_FORMAT = "yyyyMMdd"

# Column name Spark / Auto Loader uses for rescued (unparseable) data.
RESCUED_DATA_SOURCE_COLUMN = "_rescued_data"


@dataclass
class ColumnConfig:
    name: str
    logical_type: Optional[str] = None
    physical_type: Optional[str] = None
    description: Optional[str] = None
    source_column_required: bool = False
    nullable: Optional[bool] = None
    primary_key: bool = False
    transform_logic: Optional[str] = None
    transform_sources: List[str] = field(default_factory=list)
    # Value used when transformLogic evaluates to NULL (ODCS defaultValue).
    default_value: Any = None
    quality: List[Dict[str, Any]] = field(default_factory=list)
    # True for framework audit columns (property flag auditColumn: true).
    audit_column: bool = False
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass
class SourceConfig:
    name: str
    physical_name: Optional[str] = None
    source_type: Optional[str] = None
    server_id: Optional[str] = None
    raw: Dict[str, Any] = field(default_factory=dict)


@dataclass
class IngestionConfig:
    mode: str = "autoloader"
    source_path: Optional[str] = None
    source_format: Optional[str] = None
    schema_evolution_mode: Optional[str] = None
    output_mode: str = "append"
    trigger_available_now: bool = False
    read_options: Dict[str, Any] = field(default_factory=dict)
    autoloader_options: Dict[str, Any] = field(default_factory=dict)


@dataclass
class TargetConfig:
    name: str
    physical_name: Optional[str] = None
    catalog: Optional[str] = None
    schema: Optional[str] = None
    write_mode: str = "overwrite"
    merge_keys: List[str] = field(default_factory=list)

    @property
    def full_name(self):
        table = self.physical_name or self.name
        if self.catalog and self.schema:
            return f"{self.catalog}.{self.schema}.{table}"
        if self.schema:
            return f"{self.schema}.{table}"
        return table


@dataclass
class TableConfig:
    contract_id: str
    contract_name: Optional[str]
    contract_version: str
    api_version: str
    status: Optional[str]
    target: TargetConfig
    sources: List[SourceConfig]
    columns: List[ColumnConfig]
    relationships: List[Dict[str, Any]] = field(default_factory=list)
    quality_rules: List[Dict[str, Any]] = field(default_factory=list)
    custom_properties: Dict[str, Any] = field(default_factory=dict)
    raw_contract: Dict[str, Any] = field(default_factory=dict)
    ingestion: Optional[IngestionConfig] = None
    # Ordered curation steps (filter / join / deduplicate) from
    # customProperties 'mdf.transformations'. Applied before column mapping.
    transformations: List[Dict[str, Any]] = field(default_factory=list)

    @property
    def source_columns(self):
        """Columns read from the source (everything except audit columns)."""
        return [c for c in self.columns if not c.audit_column]

    @property
    def audit_columns(self):
        """Names of declared audit columns, in contract order."""
        return [c.name for c in self.columns if c.audit_column]
