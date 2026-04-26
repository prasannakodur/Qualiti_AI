from pyspark.sql.functions import col, trim, upper, lower, to_date, to_timestamp, abs as spark_abs

def apply_transformations(df, mapping_df):

    for row in mapping_df.collect():
        src = row["source_col"]
        tgt = row["target_col"]
        transform = row["transformation"]

        if src not in df.columns:
            continue

        if transform == "trim":
            df = df.withColumn(tgt, trim(col(src)))

        elif transform == "upper_trim":
            df = df.withColumn(tgt, upper(trim(col(src))))

        elif transform == "lower_trim":
            df = df.withColumn(tgt, lower(trim(col(src))))

        elif transform == "abs":
            df = df.withColumn(tgt, spark_abs(col(src)))

        elif transform == "to_date":
            df = df.withColumn(tgt, to_date(col(src)))

        elif transform == "to_timestamp":
            df = df.withColumn(tgt, to_timestamp(col(src)))

        else:
            df = df.withColumn(tgt, col(src))

    return df