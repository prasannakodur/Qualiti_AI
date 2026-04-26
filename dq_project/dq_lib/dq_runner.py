from dq_lib.utils.config_loader import load_config
from dq_lib.utils.run_id import generate_run_id
from dq_lib.utils.writer import (
    write_run_results,
    write_count_results,
    write_count_errors,
    write_transformation_errors,
    write_not_null_errors,
    write_pk_errors
)

from dq_lib.transformations import apply_transformations

from dq_lib.validations.count_validation import count_validation
from dq_lib.validations.transformation_validation import transformation_validation
from dq_lib.validations.not_null_validation import not_null_validation
from dq_lib.validations.pk_validation import pk_validation


def run_dq(spark, config_path):

    config = load_config(config_path)
    run_id = generate_run_id()

    source_df = spark.table(config["source_table"])
    target_df = spark.table(config["target_table"])

    mapping_df = spark.read.csv(config["mapping_path"], header=True, inferSchema=True)

    expected_df = apply_transformations(source_df, mapping_df)

    validation_results = []

    validation_map = {
        "count": count_validation,
        "transformation": transformation_validation,
        "not_null": not_null_validation,
        "pk": pk_validation
    }
    
    error_writer_map = {
        "count": write_count_errors,
        "transformation": write_transformation_errors,
        "not_null": write_not_null_errors,
        "pk": write_pk_errors
    }

    for val in config["validations"]:

        if val == "count":
            res = validation_map[val](expected_df, target_df)
            validation_results.append(res)
            # Write count results with source and target counts
            write_count_results(spark, res, run_id, config["table_name"])

        elif val == "transformation":
            err_df, res = validation_map[val](expected_df, target_df, mapping_df)
            validation_results.append(res)
            # Write to transformation-specific error table
            error_writer_map[val](spark, err_df, run_id, config["table_name"])

        else:  # not_null or pk
            err_df, res = validation_map[val](target_df, mapping_df)
            validation_results.append(res)
            # Write to validation-specific error table
            error_writer_map[val](spark, err_df, run_id, config["table_name"])

    # Write detailed validation results (one row per validation)
    write_run_results(spark, validation_results, run_id, config["table_name"])

    print(f"DQ Run Completed: {run_id}")