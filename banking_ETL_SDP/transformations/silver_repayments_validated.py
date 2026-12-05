from pyspark import pipelines as dp

from pyspark.sql import functions as F

from silver_transmission import (
    clean_text,
    to_date_safe,
    to_number_safe,
    add_duplicate_rule,
    add_validation,
    add_rejection_metadata
)


@dp.materialized_view(name="silver_repayments_validated")
def silver_repayments_validated():


    df = spark.read.table("bronze_repayments")


    df = clean_text(
        df,
        [
            "repayment_id",
            "loan_id",
            "payment_mode",
            "repayment_status"
        ]
    )


    df = (
        df
        .withColumn("payment_mode", F.upper("payment_mode"))
        .withColumn("repayment_status", F.upper("repayment_status"))
    )


    df = to_date_safe(df, "due_date", "yyyy-MM-dd")
    df = to_date_safe(df, "payment_date", "yyyy-MM-dd")


    df = to_number_safe(df, "emi_number", "int")


    for column_name in [
        "emi_amount",
        "amount_paid"
    ]:


        df = to_number_safe(df, column_name, "double")


    df = add_duplicate_rule(df, "repayment_id")


    rules = [
        (
            F.col("repayment_id").isNotNull() &
            (F.col("repayment_id") != ""),
            "MISSING_REPAYMENT_ID"
        ),
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("emi_number").isNotNull() &
            (F.col("emi_number") > 0),
            "INVALID_EMI_NUMBER"
        ),
        (
            F.col("due_date").isNotNull(),
            "INVALID_DUE_DATE"
        ),
        (
            F.col("emi_amount").isNotNull() &
            (F.col("emi_amount") > 0),
            "INVALID_EMI_AMOUNT"
        ),
        (
            F.col("amount_paid").isNotNull() &
            (F.col("amount_paid") >= 0),
            "INVALID_PAID_AMOUNT"
        ),
        (
            F.col("amount_paid") <= F.col("emi_amount"),
            "AMOUNT_EXCEEDS_EMI"
        ),
        (
            F.col("repayment_status").isin(
                "PAID",
                "LATE",
                "PARTIAL",
                "OVERDUE"
            ),
            "INVALID_REPAYMENT_STATUS"
        ),
        (
            (
                (F.col("repayment_status") == "PAID") &
                F.col("payment_date").isNotNull() &
                (F.col("payment_date") <= F.col("due_date")) &
                (F.col("amount_paid") == F.col("emi_amount"))
            ) |
            (
                (F.col("repayment_status") == "LATE") &
                F.col("payment_date").isNotNull() &
                (F.col("payment_date") > F.col("due_date")) &
                (F.col("amount_paid") == F.col("emi_amount"))
            ) |
            (
                (F.col("repayment_status") == "PARTIAL") &
                F.col("payment_date").isNotNull() &
                (F.col("amount_paid") > 0) &
                (F.col("amount_paid") < F.col("emi_amount"))
            ) |
            (
                (F.col("repayment_status") == "OVERDUE") &
                F.col("payment_date").isNull() &
                (F.col("amount_paid") == 0)
            ),
            "REPAYMENT_STATUS_MISMATCH"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_REPAYMENT_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_repayments")
def silver_repayments():


    return (
        spark.read.table("silver_repayments_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_repayments_rejected")
def silver_repayments_rejected():


    df = (
        spark.read.table("silver_repayments_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
