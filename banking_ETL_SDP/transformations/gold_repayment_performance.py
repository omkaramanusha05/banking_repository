from pyspark import pipelines as dp

from pyspark.sql import functions as F


@dp.materialized_view(name="gold_repayment_performance")
def gold_repayment_performance():


    repayments = spark.read.table("silver_repayments")


    loans = spark.read.table("silver_loans")


    df = repayments.join(
        loans.select(
            "loan_id",
            "branch_id",
            "branch_name",
            "loan_type"
        ),
        on="loan_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "due_month",
            F.trunc("due_date", "month")
        )
        .withColumn(
            "branch_id",
            F.coalesce(F.col("branch_id"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "branch_name",
            F.coalesce(F.col("branch_name"), F.lit("Unknown"))
        )
        .withColumn(
            "loan_type",
            F.coalesce(F.col("loan_type"), F.lit("UNKNOWN"))
        )
    )


    result = (
        df
        .groupBy(
            "due_month",
            "branch_id",
            "branch_name",
            "loan_type"
        )
        .agg(
            F.count("repayment_id").alias("emis_due"),
            F.sum(
                F.when(F.col("repayment_status") == "PAID", 1)
                .otherwise(0)
            ).alias("paid_on_time"),
            F.sum(
                F.when(F.col("repayment_status") == "LATE", 1)
                .otherwise(0)
            ).alias("paid_late"),
            F.sum(
                F.when(F.col("repayment_status") == "PARTIAL", 1)
                .otherwise(0)
            ).alias("partially_paid"),
            F.sum(
                F.when(F.col("repayment_status") == "OVERDUE", 1)
                .otherwise(0)
            ).alias("overdue_emis"),
            F.round(
                F.sum("emi_amount"), 2
            ).alias("total_emi_due"),
            F.round(
                F.sum("amount_paid"), 2
            ).alias("total_collected")
        )
        .withColumn(
            "total_outstanding",
            F.round(
                F.col("total_emi_due") - F.col("total_collected"),
                2
            )
        )
        .withColumn(
            "on_time_rate_percentage",
            F.when(
                F.col("emis_due") > 0,
                F.round(
                    F.col("paid_on_time") /
                    F.col("emis_due") * 100,
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "collection_efficiency_percentage",
            F.when(
                F.col("total_emi_due") > 0,
                F.round(
                    F.col("total_collected") /
                    F.col("total_emi_due") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result















































































































































































































































