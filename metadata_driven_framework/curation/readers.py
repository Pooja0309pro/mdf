class SourceReader:
    """Simple Delta table reader for curation source tables."""

    def __init__(self, spark):
        self.spark = spark

    def read(self, physical_table_name):
        return self.spark.table(physical_table_name)

    def read_sources(self, source_table_map):
        return {
            source_ref: self.read(table_name)
            for source_ref, table_name in source_table_map.items()
        }
