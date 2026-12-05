from pyspark import pipelines as dp

from pyspark.sql import functions as F


@dp.materialized_view(name="gold_overdue_aging")
def gold_overdue_aging():


    repayments = spark.read.table("silver_repayments")


    loans = spark.read.table("silver_loans")


    customers = spark.read.table("silver_customers")


    unpaid = (
        repayments
        .filter(
            F.col("repayment_status").isin("OVERDUE", "PARTIAL")
        )
        .withColumn(
            "outstanding_amount",
            F.round(
                F.col("emi_amount") - F.col("amount_paid"),
                2
            )
        )
    )


    loan_level = (
        unpaid
        .groupBy("loan_id")
        .agg(
            F.count("repayment_id").alias("overdue_emis"),
            F.round(
                F.sum("outstanding_amount"), 2
            ).alias("overdue_amount"),
            F.min("due_date").alias("oldest_due_date")
        )
        .withColumn(
            "days_past_due",
            F.datediff(
                F.current_date(),
                F.col("oldest_due_date")
            )
        )
        .withColumn(
            "aging_bucket",
            F.when(F.col("days_past_due") <= 30, "DPD_0_30")
            .when(F.col("days_past_due") <= 60, "DPD_31_60")
            .when(F.col("days_past_due") <= 90, "DPD_61_90")
            .otherwise("DPD_90_PLUS")
        )
    )


    df = (
        loan_level
        .join(
            loans.select(
                "loan_id",
                "customer_id",
                "branch_id",
                "branch_name",
                "loan_type"
            ),
            on="loan_id",
            how="left"
        )
        .join(
            customers.select(
                "customer_id",
                "credit_score"
            ),
            on="customer_id",
            how="left"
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
        .withColumn(
            "credit_band",
            F.when(F.col("credit_score").isNull(), "UNKNOWN")
            .when(F.col("credit_score") < 600, "LOW")
            .when(F.col("credit_score") < 700, "MEDIUM")
            .otherwise("HIGH")
        )
    )


    result = (
        df
        .groupBy(
            "branch_id",
            "branch_name",
            "loan_type",
            "credit_band",
            "aging_bucket"
        )
        .agg(
            F.count("loan_id").alias("overdue_loans"),
            F.sum("overdue_emis").alias("overdue_emis"),
            F.round(
                F.sum("overdue_amount"), 2
            ).alias("overdue_amount")
        )
        .withColumn(
            "report_date",
            F.current_date()
        )
    )


    return result
