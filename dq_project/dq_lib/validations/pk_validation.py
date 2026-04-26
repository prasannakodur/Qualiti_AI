from pyspark.sql.functions import col, count, lit

def pk_validation(target_df, mapping_df):

    pk_cols = [row["target_col"] for row in mapping_df.collect() if row["pk"] == "Y"]

    if not pk_cols:
        return None, {"validation": "pk", "status": "PASS", "failed_count": 0}

    dup_df = target_df.groupBy(pk_cols).agg(count("*").alias("cnt")).filter(col("cnt") > 1)

    error_df = None

    if dup_df.count() > 0:
        error_df = dup_df.select(
            *pk_cols,
            lit("duplicate").alias("actual"),
            lit(",".join(pk_cols)).alias("column"),
            lit("pk_duplicate").alias("rule")
        )

    failed_count = 0 if error_df is None else error_df.count()
    status = "PASS" if failed_count == 0 else "FAIL"

    return error_df, {
        "validation": "pk",
        "status": status,
        "failed_count": failed_count
    }