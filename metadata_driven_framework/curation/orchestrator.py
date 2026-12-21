from .validator import ContractValidator
from .transformations import TransformationEngine
from .writers import DeltaWriter


class CurationOrchestrator:
    def __init__(self, spark):
        self.spark = spark
        self.validator = ContractValidator()
        self.transformer = TransformationEngine()
        self.writer = DeltaWriter(spark)

    def execute(self, config, source_dataframes):
        self.validator.validate(config, require_transform_logic=True)
        result = self.transformer.apply(source_dataframes, config.columns)
        self.writer.write(result, config.target)
        return result
