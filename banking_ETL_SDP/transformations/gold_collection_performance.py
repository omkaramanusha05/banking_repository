from pyspark import pipelines as dp

from pyspark.sql import functions as F


@dp.materialized_view(name="gold_collection_performance")
def gold_collection_performance():


    collections = spark.read.table("silver_collections")


    loans = spark.read.table("silver_loans")


    df = collections.join(
        loans.select(
            "loan_id",
            "branch_id",
            "branch_name"
        ),
        on="loan_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "branch_id",
            F.coalesce(F.col("branch_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "branch_name",
            F.coalesce(F.col("branch_name"), F.lit("Unknown"))
        )
    )


    outcome = F.col("contact_outcome")


    result = (
        df
        .groupBy(
            "agent_id",
            "branch_id",
            "branch_name"
        )
        .agg(
            F.count("collection_id").alias("total_contacts"),
            F.countDistinct("loan_id").alias("loans_contacted"),
            F.sum(
                F.when(outcome == "PAID", 1).otherwise(0)
            ).alias("paid_outcomes"),
            F.sum(
                F.when(outcome == "PROMISE_TO_PAY", 1).otherwise(0)
            ).alias("promise_to_pay_outcomes"),
            F.sum(
                F.when(outcome == "NO_RESPONSE", 1).otherwise(0)
            ).alias("no_response_outcomes"),
            F.sum(
                F.when(outcome == "DISPUTE", 1).otherwise(0)
            ).alias("dispute_outcomes"),
            F.sum(
                F.when(outcome == "WRONG_NUMBER", 1).otherwise(0)
            ).alias("wrong_number_outcomes")
        )
        .withColumn(
            "resolution_rate_percentage",
            F.when(
                F.col("total_contacts") > 0,
                F.round(
                    F.col("paid_outcomes") /
                    F.col("total_contacts") * 100,
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "engagement_rate_percentage",
            F.when(
                F.col("total_contacts") > 0,
                F.round(
                    (
                        F.col("paid_outcomes") +
                        F.col("promise_to_pay_outcomes")
                    ) /
                    F.col("total_contacts") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result

