from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window




def clean_text(df, columns):


    for column_name in columns:


        df = df.withColumn(
            column_name,
            F.trim(F.col(column_name))
        )


    return df




def to_date_safe(df, column_name, date_format):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{date_format}')"
        ).cast("date")
    )




def to_timestamp_safe(df, column_name, timestamp_format):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_to_timestamp({column_name}, '{timestamp_format}')"
        )
    )




def to_number_safe(df, column_name, data_type):


    return df.withColumn(
        column_name,
        F.expr(
            f"try_cast({column_name} AS {data_type})"
        )
    )




def add_validation(df, rules):


    rejection_reasons = [
        F.when(
            ~F.coalesce(condition, F.lit(False)),
            F.lit(reason)
        )
        for condition, reason in rules
    ]


    df = (
        df
        .withColumn(
            "validation_reason",
            F.concat_ws("; ", *rejection_reasons)
        )
        .withColumn(
            "record_status",
            F.when(
                F.col("validation_reason") == "",
                F.lit("VALID")
            ).otherwise(F.lit("REJECTED"))
        )
    )


    return df




def add_duplicate_rule(df, key_column):


    duplicate_window = (
        Window
        .partitionBy(key_column)
    )


    return df.withColumn(
        "duplicate_count",
        F.count("*").over(duplicate_window)
    )




def add_rejection_metadata(df):


    return (
        df
        .withColumn(
            "rejected_timestamp",
            F.current_timestamp()
        )
    )
