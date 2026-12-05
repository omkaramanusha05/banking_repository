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



@dp.materialized_view(name="silver_loans_validated")
def silver_loans_validated():


    df = spark.read.table("bronze_loans")


    df = clean_text(
        df,
        [
            "loan_id",
            "customer_id",
            "branch_id",
            "branch_name",
            "loan_type",
            "loan_status"
        ]
    )


    df = (
        df
        .withColumn("branch_name", F.initcap("branch_name"))
        .withColumn("loan_type", F.upper("loan_type"))
        .withColumn("loan_status", F.upper("loan_status"))
    )


    df = to_date_safe(df, "disbursement_date", "yyyy-MM-dd")

    df = to_number_safe(df, "loan_amount", "double")
    df = to_number_safe(df, "interest_rate", "double")
    df = to_number_safe(df, "emi_amount", "double")
    df = to_number_safe(df, "tenure_months", "int")


    df = add_duplicate_rule(df, "loan_id")


    rules = [
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("customer_id").isNotNull() &
            (F.col("customer_id") != ""),
            "MISSING_CUSTOMER_ID"
        ),
        (
            F.col("branch_id").isNotNull() &
            (F.col("branch_id") != ""),
            "MISSING_BRANCH_ID"
        ),
        (
            F.col("branch_name").isNotNull() &
            (F.col("branch_name") != ""),
            "MISSING_BRANCH_NAME"
        ),
        (
            F.col("loan_type").isin(
                "PERSONAL",
                "BUSINESS",
                "AUTO",
                "HOME",
                "EDUCATION",
                "GOLD_LOAN"
            ),
            "INVALID_LOAN_TYPE"
        ),
        (
            F.col("loan_amount").isNotNull() &
            (F.col("loan_amount") > 0),
            "INVALID_LOAN_AMOUNT"
        ),
        (
            F.col("interest_rate").isNotNull() &
            (F.col("interest_rate") > 0) &
            (F.col("interest_rate") <= 100),
            "INVALID_INTEREST_RATE"
        ),
        (
            F.col("tenure_months").isNotNull() &
            (F.col("tenure_months") > 0),
            "INVALID_TENURE_MONTHS"
        ),
        (
            F.col("emi_amount").isNotNull() &
            (F.col("emi_amount") > 0),
            "INVALID_EMI_AMOUNT"
        ),
        (
            F.col("disbursement_date").isNotNull(),
            "INVALID_DISBURSEMENT_DATE"
        ),
        (
            F.col("loan_status").isin(
                "ACTIVE",
                "CLOSED",
                "DEFAULTED",
                "PENDING"
            ),
            "INVALID_LOAN_STATUS"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_LOAN_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_loans")
def silver_loans():


    return (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_loans_rejected")
def silver_loans_rejected():


    df = (
        spark.read.table("silver_loans_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
