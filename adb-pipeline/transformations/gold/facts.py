"""
Gold layer - FACTS (star schema, bfsi_data.gold)

* One fact per business process, at the lowest available grain.
* Every fact carries conformed foreign keys (customer_id, account_id, branch_id, ...)
  and a date_key (yyyyMMdd) that joins to gold.dim_date.
* Foreign keys missing in the source record are resolved from the parent
  entity (e.g. customer_id of a transaction via its account).
* Measures are additive DECIMALs; derived flags / signed amounts are added
  so BI tools need no business logic.
"""

import functools

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.common import UNKNOWN_KEY, date_key, gold_schema, read_silver

GOLD = gold_schema()
FACT_PROPS = {"quality": "gold", "layer": "fact"}

# Mandatory dimension foreign keys: NULL -> -1 so every row joins to the
# dimension's 'Unknown' member. merchant_id / beneficiary_id stay NULL when
# the relationship does not apply (e.g. ATM withdrawal has no merchant).
RESOLVED_FKS = ["date_key", "customer_id", "account_id", "branch_id", "product_id",
                "channel_id", "card_id", "loan_id", "policy_id"]


def silver(table_name):
    return read_silver(table_name, business_only=False)


def fact(name, comment, key, cluster_by, warn=None):
    """Standard decorator stack for every fact table (warn = extra WARN expectations).

    Must be the only decorator on the function: it needs the raw DataFrame
    function to apply the -1 foreign-key resolution.
    """
    def wrapper(build_df):
        @functools.wraps(build_df)
        def resolved():
            df = build_df()
            return df.na.fill(UNKNOWN_KEY, subset=[c for c in RESOLVED_FKS if c in df.columns])

        dataset = dp.expect_or_fail(f"{key}_not_null", f"{key} IS NOT NULL")(resolved)
        dataset = dp.expect("date_key_resolved", f"date_key <> {UNKNOWN_KEY}")(dataset)
        if warn:
            dataset = dp.expect_all(warn)(dataset)
        return dp.materialized_view(
            name=f"{GOLD}.{name}",
            comment=comment,
            table_properties=FACT_PROPS,
            cluster_by=cluster_by,
        )(dataset)
    return wrapper


# =====================================================
# FACT_TRANSACTIONS  (on-prem daily + real-time Event Hubs)
# =====================================================

@fact("fact_transactions",
      "Account transactions (grain: one row per transaction_id). "
      "signed_amount: Credit = +amount; Debit / Fee / Transfer = -amount",
      key="transaction_id", cluster_by=["date_key", "account_id"],
      warn={"account_resolved": f"customer_id <> {UNKNOWN_KEY}"})
def fact_transactions():
    accounts = silver("accounts").select("account_id", "customer_id", "branch_id", "product_id")
    return (
        silver("transactions").alias("t")
        .join(accounts, "account_id", "left")
        .select(
            "transaction_id",
            date_key("transaction_time").alias("date_key"),
            "account_id", "customer_id", "branch_id", "product_id",
            "channel_id", "merchant_id",
            "transaction_time", "transaction_type", "reference_code",
            "amount",
            F.when(F.col("transaction_type") == "Credit", F.col("amount"))
             .otherwise(-F.col("amount")).alias("signed_amount"),
            F.col("_source_system").alias("source_system"),
        )
    )


# =====================================================
# FACT_CARD_TRANSACTIONS
# =====================================================

@fact("fact_card_transactions",
      "Card transactions (grain: one row per card_transaction_id)",
      key="card_transaction_id", cluster_by=["date_key", "card_id"])
def fact_card_transactions():
    cards = silver("cards").select("card_id", "customer_id", "account_id")
    return (
        silver("card_transactions")
        .join(cards, "card_id", "left")
        .select(
            "card_transaction_id",
            date_key("transaction_time").alias("date_key"),
            "card_id", "customer_id", "account_id", "merchant_id",
            "transaction_time", "transaction_status", "amount",
        )
    )


# =====================================================
# FACT_LOANS  (loan origination)
# =====================================================

@fact("fact_loans",
      "Loan origination (grain: one row per loan_id). monthly_emi uses the "
      "standard reducing-balance formula; annual_rate is a percentage",
      key="loan_id", cluster_by=["date_key", "customer_id"])
def fact_loans():
    r = F.col("annual_rate") / F.lit(1200)                 # monthly rate
    n = F.col("tenure_months")
    growth = F.pow(F.lit(1) + r, n)
    emi = F.when(r > 0, F.col("principal") * r * growth / (growth - 1)) \
           .otherwise(F.col("principal") / n)
    return silver("loans").select(
        "loan_id",
        date_key("issued_on").alias("date_key"),
        "customer_id", "branch_id",
        "loan_type", F.col("status").alias("loan_status"), "issued_on",
        "principal", "annual_rate", "tenure_months",
        emi.cast("decimal(18,2)").alias("monthly_emi"),
        (emi * n).cast("decimal(18,2)").alias("total_repayable"),
    )


# =====================================================
# FACT_LOAN_PAYMENTS
# =====================================================

@fact("fact_loan_payments",
      "Loan repayments (grain: one row per payment_id)",
      key="payment_id", cluster_by=["date_key", "loan_id"])
def fact_loan_payments():
    loans = silver("loans").select("loan_id", "customer_id", "branch_id", "loan_type")
    return (
        silver("loan_payments")
        .join(loans, "loan_id", "left")
        .select(
            "payment_id",
            date_key("paid_on").alias("date_key"),
            "loan_id", "customer_id", "branch_id", "loan_type",
            "paid_on", "payment_status", "amount",
            (F.col("payment_status") == "Late").alias("is_late"),
        )
    )


# =====================================================
# FACT_PAYMENT_ORDERS
# =====================================================

@fact("fact_payment_orders",
      "Outgoing payment orders (grain: one row per order_id)",
      key="order_id", cluster_by=["date_key", "customer_id"])
def fact_payment_orders():
    return silver("payment_orders").select(
        "order_id",
        date_key("created_at").alias("date_key"),
        "customer_id", "account_id", "beneficiary_id",
        "payment_rail", "order_status", "created_at", "amount",
    )


# =====================================================
# FACT_FIXED_DEPOSITS
# =====================================================

@fact("fact_fixed_deposits",
      "Fixed deposits (grain: one row per deposit_id). date_key = maturity date",
      key="deposit_id", cluster_by=["date_key", "customer_id"])
def fact_fixed_deposits():
    years = F.col("term_months") / F.lit(12)
    maturity_value = F.col("principal") * F.pow(F.lit(1) + F.col("annual_rate") / F.lit(400), years * 4)
    return silver("fixed_deposits").select(
        "deposit_id",
        date_key("maturity_date").alias("date_key"),
        "customer_id", "account_id",
        F.col("status").alias("deposit_status"), "maturity_date",
        "principal", "annual_rate", "term_months",
        # quarterly compounding (standard for Indian bank FDs)
        maturity_value.cast("decimal(18,2)").alias("estimated_maturity_value"),
    )


# =====================================================
# FACT_INVESTMENTS
# =====================================================

@fact("fact_investments",
      "Customer investments (grain: one row per investment_id)",
      key="investment_id", cluster_by=["date_key", "customer_id"])
def fact_investments():
    return silver("investments").select(
        "investment_id",
        date_key("invested_on").alias("date_key"),
        "customer_id", "investment_type", "risk_profile", "invested_on", "amount",
    )


# =====================================================
# FACT_INSURANCE_CLAIMS
# =====================================================

@fact("fact_insurance_claims",
      "Insurance claims with policy attributes (grain: one row per claim_id)",
      key="claim_id", cluster_by=["date_key", "policy_id"])
def fact_insurance_claims():
    policies = silver("insurance_policies").select(
        "policy_id", "customer_id", "policy_type", "premium", "sum_insured")
    return (
        silver("insurance_claims")
        .join(policies, "policy_id", "left")
        .select(
            "claim_id",
            date_key("filed_on").alias("date_key"),
            "policy_id", "customer_id", "policy_type",
            "claim_status", "filed_on",
            "claim_amount", "sum_insured",
            F.when(F.col("sum_insured") > 0,
                   (F.col("claim_amount") / F.col("sum_insured")).cast("decimal(9,4)"))
             .alias("claim_to_cover_ratio"),
        )
    )


# =====================================================
# FACT_COMPLAINTS
# =====================================================

@fact("fact_complaints",
      "Customer complaints (grain: one row per complaint_id)",
      key="complaint_id", cluster_by=["date_key", "customer_id"])
def fact_complaints():
    return silver("complaints").select(
        "complaint_id",
        date_key("opened_at").alias("date_key"),
        "customer_id", "account_id", "subject", "priority",
        F.col("status").alias("complaint_status"), "opened_at",
        F.lit(1).alias("complaint_count"),
    )
