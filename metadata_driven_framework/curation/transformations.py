from pyspark.sql import functions as F


class TransformationEngine:
    """Applies ODCS property transformLogic using Spark SQL expressions."""

    def apply(self, source_dataframes, columns):
        if len(source_dataframes) != 1:
            raise NotImplementedError(
                "This starter supports one prepared source DataFrame. "
                "Add an explicit join plan for multiple sources."
            )
        df = next(iter(source_dataframes.values()))
        expressions = []
        for column in columns:
            if not column.transform_logic:
                raise ValueError(f"Missing transformLogic for {column.name}")
            expr = F.expr(column.transform_logic)
            if column.physical_type:
                expr = expr.cast(column.physical_type)
            expressions.append(expr.alias(column.name))
        return df.select(*expressions)


class FilterEngine:
    def apply(self, df, conditions):
        for condition in conditions:
            df = df.filter(F.expr(condition))
        return df
