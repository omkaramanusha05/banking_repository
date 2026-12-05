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


@dp.materialized_view(name="silver_collections_validated")
def silver_collections_validated():


    df = spark.read.table("bronze_collections")


    df = clean_text(
        df,
        [
            "collection_id",
            "loan_id",
            "contact_channel",
            "agent_id",
            "contact_outcome"
        ]
    )


    df = (
        df
        .withColumn("contact_channel", F.upper("contact_channel"))
        .withColumn("agent_id", F.upper("agent_id"))
        .withColumn("contact_outcome", F.upper("contact_outcome"))
    )


    df = to_date_safe(df, "contact_date", "yyyy-MM-dd")


    df = add_duplicate_rule(df, "collection_id")


    rules = [
        (
            F.col("collection_id").isNotNull() &
            (F.col("collection_id") != ""),
            "MISSING_COLLECTION_ID"
        ),
        (
            F.col("loan_id").isNotNull() &
            (F.col("loan_id") != ""),
            "MISSING_LOAN_ID"
        ),
        (
            F.col("contact_date").isNotNull() &
            (F.col("contact_date") <= F.current_date()),
            "INVALID_CONTACT_DATE"
        ),
        (
            F.col("contact_channel").isin(
                "CALL",
                "SMS",
                "EMAIL",
                "VISIT"
            ),
            "INVALID_CONTACT_CHANNEL"
        ),
        (
            F.col("agent_id").isNotNull() &
            (F.col("agent_id") != ""),
            "MISSING_AGENT_ID"
        ),
        (
            F.col("contact_outcome").isin(
                "PAID",
                "PROMISE_TO_PAY",
                "NO_RESPONSE",
                "DISPUTE",
                "WRONG_NUMBER"
            ),
            "INVALID_CONTACT_OUTCOME"
        ),
        (
            F.col("duplicate_count") == 1,
            "DUPLICATE_COLLECTION_ID"
        )
    ]


    return add_validation(df, rules)




@dp.materialized_view(name="silver_collections")
def silver_collections():


    return (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "VALID")
        .drop(
            "record_status",
            "validation_reason",
            "duplicate_count"
        )
    )




@dp.materialized_view(name="silver_collections_rejected")
def silver_collections_rejected():


    df = (
        spark.read.table("silver_collections_validated")
        .filter(F.col("record_status") == "REJECTED")
    )


    return add_rejection_metadata(df)
