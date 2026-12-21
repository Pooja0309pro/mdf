from .validator import ContractValidator
from .transformations import TransformationEngine
from .writers import DeltaWriter


class CurationOrchestrator:
    """
    Runs one target-table curation execution.

    source_dataframes are supplied by the caller after resolving ODCS
    source references to physical source tables. This avoids guessing
    how a client encodes source locations in ODCS.
    """

    def __init__(self, spark):
        self.spark = spark
        self.validator = ContractValidator()
        self.transformer = TransformationEngine()
        self.writer = DeltaWriter(spark)

    def execute(self, config, source_dataframes):
        self.validator.validate(config)

        result_df = self.transformer.apply(
            source_dataframes=source_dataframes,
            columns=config.columns
        )

        self.writer.write(result_df, config.target)

        return result_df
