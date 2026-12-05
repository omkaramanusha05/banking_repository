from pyspark import pipelines as dp

from pyspark.sql import functions as F


@dp.materialized_view(name="gold_portfolio_summary")
def gold_portfolio_summary():


    df = spark.read.table("silver_loans")


    df = df.withColumn(
        "disbursement_month",
        F.trunc("disbursement_date", "month")
    )


    result = (
        df
        .groupBy(
            "disbursement_month",
            "branch_id",
            "branch_name",
            "loan_type"
        )
        .agg(
            F.count("loan_id").alias("total_loans"),
            F.round(
                F.sum("loan_amount"), 2
            ).alias("total_disbursed_amount"),
            F.round(
                F.sum("emi_amount"), 2
            ).alias("total_monthly_emi"),
            F.round(
                F.avg("interest_rate"), 2
            ).alias("avg_interest_rate"),
            F.sum(
                F.when(F.col("loan_status") == "ACTIVE", 1)
                .otherwise(0)
            ).alias("active_loans"),
            F.sum(
                F.when(F.col("loan_status") == "CLOSED", 1)
                .otherwise(0)
            ).alias("closed_loans"),
            F.sum(
                F.when(F.col("loan_status") == "DEFAULTED", 1)
                .otherwise(0)
            ).alias("defaulted_loans")
        )
    )


    return result
