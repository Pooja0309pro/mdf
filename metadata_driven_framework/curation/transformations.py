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
            if column.default_value is not None:
                # ODCS defaultValue: used when the transformed value is NULL.
                default = F.lit(column.default_value)
                if column.physical_type:
                    default = default.cast(column.physical_type)
                expr = F.coalesce(expr, default)
            expressions.append(expr.alias(column.name))
        return df.select(*expressions)


class FilterEngine:
    def apply(self, df, conditions):
        for condition in conditions:
            df = df.filter(F.expr(condition))
        return df


class StepEngine:
    """Applies ordered 'mdf.transformations' steps to the primary source.

    Supported step types:
      - filter:      keep rows matching all 'conditions' (Spark SQL).
      - join:        join 'table' as 'alias' using 'how' (inner | left)
                     and the Spark SQL condition 'on'.
      - deduplicate: keep one row per 'keys', the first by 'orderBy'.
    Steps run in the order listed, before ODCS column mapping, so they
    reference source column names (qualified by source name or alias).
    """

    ROW_NUMBER_COLUMN = "__mdf_row_number"

    def __init__(self, spark):
        self.spark = spark
        self.filter_engine = FilterEngine()

    @staticmethod
    def _as_list(value):
        if value is None:
            return []
        return value if isinstance(value, list) else [value]

    def apply(self, df, steps):
        for step in steps or []:
            step_type = str(step.get("type", "")).strip().lower()
            if step_type == "filter":
                df = self.filter_engine.apply(
                    df, self._as_list(step.get("conditions"))
                )
            elif step_type == "join":
                df = self._join(df, step)
            elif step_type == "deduplicate":
                df = self._deduplicate(df, step)
            else:
                raise ValueError(f"Unsupported transformation step: {step}")
        return df

    def _join(self, df, step):
        how = str(step.get("how", "inner")).strip().lower()
        right = self.spark.table(step["table"]).alias(step["alias"])
        return df.join(right, F.expr(step["on"]), how)

    def _deduplicate(self, df, step):
        keys = self._as_list(step.get("keys"))
        # Without orderBy the kept row per key is arbitrary.
        order_by = self._as_list(step.get("orderBy")) or keys
        window = (
            f"row_number() OVER (PARTITION BY {', '.join(keys)} "
            f"ORDER BY {', '.join(order_by)})"
        )
        return (
            df.withColumn(self.ROW_NUMBER_COLUMN, F.expr(window))
            .filter(F.col(self.ROW_NUMBER_COLUMN) == 1)
            .drop(self.ROW_NUMBER_COLUMN)
        )
