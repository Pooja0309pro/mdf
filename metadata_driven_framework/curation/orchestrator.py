from .validator import ContractValidator
from .transformations import TransformationEngine, StepEngine
from .writers import DeltaWriter


class CurationOrchestrator:
    def __init__(self, spark):
        self.spark = spark
        self.validator = ContractValidator()
        self.transformer = TransformationEngine()
        self.steps = StepEngine(spark)
        self.writer = DeltaWriter(spark)

    def execute(self, config, source_dataframes):
        self.validator.validate(config, require_transform_logic=True)

        if config.transformations:
            if len(source_dataframes) != 1:
                raise ValueError(
                    "mdf.transformations expects one primary source "
                    "DataFrame; other tables are added with join steps."
                )
            source_name, df = next(iter(source_dataframes.items()))
            # Alias the primary source so steps and transformLogic can use
            # qualified names such as murex_trade_bronze.trade_id.
            df = self.steps.apply(df.alias(source_name), config.transformations)
            source_dataframes = {source_name: df}

        result = self.transformer.apply(source_dataframes, config.columns)
        self.writer.write(result, config.target)
        return result
