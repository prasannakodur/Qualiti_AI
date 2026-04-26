from pyspark.sql.functions import lit, current_timestamp

def write_run_results(spark, validation_results, run_id, table_name):
    """
    Write one row per validation with detailed status.
    Now returns detailed validation results instead of summary.
    """
    # Create one row per validation
    rows = []
    for result in validation_results:
        rows.append({
            "run_id": run_id,
            "table_name": table_name,
            "validation_name": result["validation"],
            "status": result["status"],
            "failed_count": result["failed_count"]
        })
    
    df = spark.createDataFrame(rows).withColumn("run_ts", current_timestamp())
    
    df.write.format("delta") \
        .mode("append") \
        .saveAsTable("test.default.dq_run_results")


def write_count_results(spark, count_result, run_id, table_name):
    """
    Write count validation results with source and target counts.
    """
    row = {
        "run_id": run_id,
        "table_name": table_name,
        "source_count": count_result["source_count"],
        "target_count": count_result["target_count"],
        "status": count_result["status"]
    }
    
    df = spark.createDataFrame([row]).withColumn("run_ts", current_timestamp())
    
    df.write.format("delta") \
        .mode("append") \
        .saveAsTable("test.default.dq_count_results")


def write_count_errors(spark, error_df, run_id, table_name):
    """
    Write count validation errors to dedicated table.
    """
    if error_df is None:
        return
    
    final_df = error_df \
        .withColumn("run_id", lit(run_id)) \
        .withColumn("table_name", lit(table_name)) \
        .withColumn("error_ts", current_timestamp())
    
    final_df.write.format("delta") \
        .mode("append") \
        .saveAsTable("test.default.dq_count_errors")


def write_transformation_errors(spark, error_df, run_id, table_name):
    """
    Write transformation validation errors to dedicated table.
    """
    if error_df is None:
        return
    
    final_df = error_df \
        .withColumn("run_id", lit(run_id)) \
        .withColumn("table_name", lit(table_name)) \
        .withColumn("error_ts", current_timestamp())
    
    final_df.write.format("delta") \
        .mode("append") \
        .saveAsTable("test.default.dq_transformation_errors")


def write_not_null_errors(spark, error_df, run_id, table_name):
    """
    Write not null validation errors to dedicated table.
    """
    if error_df is None:
        return
    
    final_df = error_df \
        .withColumn("run_id", lit(run_id)) \
        .withColumn("table_name", lit(table_name)) \
        .withColumn("error_ts", current_timestamp())
    
    final_df.write.format("delta") \
        .mode("append") \
        .saveAsTable("test.default.dq_not_null_errors")


def write_pk_errors(spark, error_df, run_id, table_name):
    """
    Write primary key validation errors to dedicated table.
    """
    if error_df is None:
        return
    
    final_df = error_df \
        .withColumn("run_id", lit(run_id)) \
        .withColumn("table_name", lit(table_name)) \
        .withColumn("error_ts", current_timestamp())
    
    final_df.write.format("delta") \
        .mode("append") \
        .saveAsTable("test.default.dq_pk_errors")