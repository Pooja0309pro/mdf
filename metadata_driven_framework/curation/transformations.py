from pyspark.sql import functions as F


class TransformationEngine:
    """
    Applies column-level transformLogic.

    transformLogic is interpreted as a Spark SQL expression. Only use
    trusted, reviewed contracts. Production deployments should add an
    expression allowlist/parser and restrict supported functions.
    """

    def apply(self, source_dataframes, columns):
        if not source_dataframes:
            raise ValueError("No source DataFrames were supplied.")

        # Build a joined working frame when multiple source frames exist.
        # Join definitions are not inferred; caller must supply a prepared
        # DataFrame when joins are required.
        if len(source_dataframes) != 1:
            raise NotImplementedError(
                "Multiple source DataFrames require an explicit join "
                "plan. Do not infer joins from column lineage."
            )

        df = next(iter(source_dataframes.values()))
        expressions = []

        for column in columns:
            if not column.transform_logic:
                raise ValueError(
                    f"Missing transformLogic for {column.name}"
                )

            expression = F.expr(column.transform_logic)

            if column.physical_type:
                expression = expression.cast(column.physical_type)

            expressions.append(expression.alias(column.name))

        return df.select(*expressions)


class FilterEngine:
    def apply(self, df, conditions):
        for condition in conditions:
            df = df.filter(F.expr(condition))
        return df
