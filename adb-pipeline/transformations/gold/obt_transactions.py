"""
Gold layer - ONE BIG TABLE (OBT)

obt_transactions: fully denormalised, analytics-ready table at TRANSACTION grain.
fact_transactions joined to every conformed dimension (date, account, product,
branch, customer, channel, merchant). Intended for BI tools, Genie and ad-hoc
analysis where users should not write joins.

Unresolved dimension members are labelled 'Unknown' so no transaction is lost
and group-bys never produce NULL buckets.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.common import UNKNOWN_LABEL, gold_schema, read_gold

GOLD = gold_schema()
UNKNOWN = F.lit(UNKNOWN_LABEL)
gold = read_gold


def label(col_name):
    """Descriptive attribute with 'Unknown' default member."""
    return F.coalesce(F.col(col_name), UNKNOWN).alias(col_name)


@dp.materialized_view(
    name=f"{GOLD}.obt_transactions",
    comment="One Big Table - every transaction with date, account, product, branch, "
            "customer, channel and merchant attributes (grain: one row per transaction_id)",
    table_properties={"quality": "gold", "layer": "obt"},
    cluster_by=["transaction_date", "customer_id"],
)
@dp.expect_or_fail("transaction_id_not_null", "transaction_id IS NOT NULL")
@dp.expect("customer_resolved", "customer_name <> 'Unknown'")
@dp.expect("merchant_resolved", "merchant_id IS NULL OR merchant_name <> 'Unknown'")
def obt_transactions():
    f = gold("fact_transactions")

    d = gold("dim_date").select(
        "date_key", F.col("date").alias("transaction_date"), "year", "quarter", "month",
        "month_name", "year_month", "day_name", "is_weekend", "financial_year")

    a = gold("dim_account").select(
        "account_id", "account_number", "account_type", "account_status",
        "account_opened_on", "current_balance",
        "product_name", "product_category",
        "branch_name", "branch_city", "branch_state")

    c = gold("dim_customer").select(
        "customer_id", "customer_name", "gender", "date_of_birth", "customer_city",
        "customer_state", "customer_since", "kyc_status", "credit_score",
        "credit_score_band")

    ch = gold("dim_channel").select("channel_id", "channel_name")

    m = gold("dim_merchant").select(
        "merchant_id", "merchant_name", "merchant_category", "merchant_city", "merchant_state")

    joined = (
        f.join(d, "date_key", "left")
         .join(a, "account_id", "left")
         .join(c, "customer_id", "left")
         .join(ch, "channel_id", "left")
         .join(m, "merchant_id", "left")
    )

    return joined.select(
        # ---- keys
        "transaction_id", "date_key", "account_id", "customer_id", "branch_id",
        "product_id", "channel_id", "merchant_id",
        # ---- transaction
        "transaction_time", "transaction_type", "reference_code", "source_system",
        "amount", "signed_amount",
        F.when(F.col("amount") >= 100000, "High (>=1L)")
         .when(F.col("amount") >= 10000, "Medium (10K-1L)")
         .otherwise("Low (<10K)").alias("amount_band"),
        F.hour("transaction_time").alias("transaction_hour"),
        # ---- date
        "transaction_date", "year", "quarter", "month", "month_name", "year_month",
        "day_name", "is_weekend", "financial_year",
        # ---- account / product / branch
        "account_number", label("account_type"), label("account_status"),
        "account_opened_on", "current_balance",
        label("product_name"), label("product_category"),
        label("branch_name"), label("branch_city"), label("branch_state"),
        # ---- customer
        # age is not stored (it changes daily); derive it at query time / in the metric view
        label("customer_name"), label("gender"), "date_of_birth",
        label("customer_city"), label("customer_state"), "customer_since",
        F.coalesce("kyc_status", F.lit("Not Available")).alias("kyc_status"),
        "credit_score",
        F.coalesce("credit_score_band", F.lit("Not Available")).alias("credit_score_band"),
        # ---- channel / merchant
        label("channel_name"),
        F.when(F.col("merchant_id").isNull(), F.lit("No Merchant"))
         .otherwise(F.coalesce("merchant_name", UNKNOWN)).alias("merchant_name"),
        label("merchant_category"), label("merchant_city"), label("merchant_state"),
    )
