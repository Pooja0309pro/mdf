from typing import Dict


class SourceReader:
    """Reads configured Delta tables. Other source types can be plugged in."""

    def __init__(self, spark):
        self.spark = spark

    def read_delta_table(self, table_name):
        return self.spark.table(table_name)

    def read_sources(self, source_table_map: Dict[str, str]):
        """
        source_table_map maps ODCS source reference names to actual
        Spark table names, e.g. {"customer_source": "cat.bronze.customer"}.
        """
        result = {}
        for source_ref, physical_table in source_table_map.items():
            result[source_ref] = self.read_delta_table(physical_table)
        return result
