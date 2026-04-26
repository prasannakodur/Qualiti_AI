from pyspark.sql.functions import col, lit

def transformation_validation(expected_df, target_df, mapping_df):

    pk_cols = [row["target_col"] for row in mapping_df.collect() if row["pk"] == "Y"]

    join_cond = [expected_df[c] == target_df[c] for c in pk_cols]

    joined_df = expected_df.alias("exp").join(
        target_df.alias("act"),
        join_cond,
        "inner"
    )

    error_df = None

    for row in mapping_df.collect():
        if row["transformation"] != "none":
            col_name = row["target_col"]

            condition = (
                (col(f"exp.{col_name}") != col(f"act.{col_name}")) |
                (col(f"exp.{col_name}").isNull() != col(f"act.{col_name}").isNull())
            )

            temp = joined_df.filter(condition).select(
                *[col(f"exp.{pk}").alias(pk) for pk in pk_cols],
                col(f"exp.{col_name}").cast("string").alias("expected"),
                col(f"act.{col_name}").cast("string").alias("actual"),
                lit(col_name).alias("column"),
                lit("transformation").alias("rule")
            )

            error_df = temp if error_df is None else error_df.union(temp)

    failed_count = 0 if error_df is None else error_df.count()
    status = "PASS" if failed_count == 0 else "FAIL"

    return error_df, {
        "validation": "transformation",
        "status": status,
        "failed_count": failed_count
    }