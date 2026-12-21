from delta.tables import DeltaTable


class DeltaWriter:
    def __init__(self, spark):
        self.spark = spark

    def write(self, df, target):
        table_name = target.full_name
        mode = (target.write_mode or "overwrite").lower()

        if mode in {"overwrite", "append"}:
            (df.write
               .format("delta")
               .mode(mode)
               .saveAsTable(table_name))
            return

        if mode == "merge":
            if not self.spark.catalog.tableExists(table_name):
                raise ValueError(
                    f"Merge target does not exist: {table_name}"
                )
            if not target.merge_keys:
                raise ValueError("Merge keys are required.")

            # Quote identifiers to support reserved words and special chars.
            predicates = [
                f"t.`{key.replace('`', '``')}` = "
                f"s.`{key.replace('`', '``')}`"
                for key in target.merge_keys
            ]
            condition = " AND ".join(predicates)

            (DeltaTable.forName(self.spark, table_name)
             .alias("t")
             .merge(df.alias("s"), condition)
             .whenMatchedUpdateAll()
             .whenNotMatchedInsertAll()
             .execute())
            return

        raise ValueError(f"Unsupported write mode: {mode}")
