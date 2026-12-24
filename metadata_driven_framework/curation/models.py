from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


# Technical audit columns appended by the ingestion framework to every Bronze
# table, after the ODCS contract columns. Contract columns must not use these.
AUDIT_COLUMN_NAMES = (
    "source_file_path",
    "source_file_name",
    "load_id",
    "load_timestamp",
    "rescued_data",
)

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
