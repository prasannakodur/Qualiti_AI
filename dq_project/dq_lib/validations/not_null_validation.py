from pyspark.sql.functions import col, lit

def not_null_validation(target_df, mapping_df):

    error_df = None
    
    # Extract primary key columns
    pk_cols = [row["target_col"] for row in mapping_df.collect() if row["pk"] == "Y"]

    for row in mapping_df.collect():
        if row["nullable"] == "N":
            col_name = row["target_col"]

            temp = target_df.filter(col(col_name).isNull()).select(
                *[col(pk).alias(pk) for pk in pk_cols],
                col(col_name).cast("string").alias("actual"),
                lit(col_name).alias("column"),
                lit("not_null").alias("rule")
            )

            error_df = temp if error_df is None else error_df.union(temp)

    failed_count = 0 if error_df is None else error_df.count()
    status = "PASS" if failed_count == 0 else "FAIL"

    return error_df, {
        "validation": "not_null",
        "status": status,
        "failed_count": failed_count
    }