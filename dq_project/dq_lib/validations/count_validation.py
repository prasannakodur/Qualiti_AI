def count_validation(expected_df, target_df):

    exp_count = expected_df.count()
    tgt_count = target_df.count()

    status = "PASS" if exp_count == tgt_count else "FAIL"

    return {
        "validation": "count",
        "status": status,
        "failed_count": abs(exp_count - tgt_count),
        "source_count": exp_count,
        "target_count": tgt_count
    }