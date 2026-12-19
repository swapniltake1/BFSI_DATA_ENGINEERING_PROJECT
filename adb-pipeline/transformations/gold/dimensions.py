"""
Gold layer - DIMENSIONS (star schema, bfsi_data.gold)

* Current-state (SCD Type 1) dimensions built from the silver layer.
* Natural business keys are kept as dimension keys (stable across refreshes,
  join directly to fact foreign keys).
* Technical/lineage columns (prefixed with '_') from silver are not exposed.
* Simple 1:1 dimensions are config-driven (SIMPLE_DIMENSIONS); enriched
  dimensions (customer, account, card) are defined explicitly below.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from utilities.common import gold_schema, load_config, read_silver, with_unknown_member

CFG = load_config()
GOLD = gold_schema()
PII_MASK = f"{GOLD}.mask_pii"
DATE_DIM_START = spark.conf.get("gold.date_dim_start", "2000-01-01")
DATE_DIM_END = spark.conf.get("gold.date_dim_end", "2035-12-31")

GOLD_PROPS = {"quality": "gold", "layer": "dimension"}


silver = read_silver  # batch read of a silver table without '_' technical columns


# =====================================================
# SIMPLE DIMENSIONS (config-driven)
#   source  : silver table
#   key     : dimension key (natural key)
#   rename  : optional {silver_col: gold_col}
# =====================================================

SIMPLE_DIMENSIONS = CFG["simple_dimensions"]  # defined in config/pipeline_config.json


def register_simple_dimension(dim_name, cfg):
    @dp.materialized_view(
        name=f"{GOLD}.{dim_name}",
        comment=f"Dimension {dim_name} (grain: one row per {cfg['key']})",
        table_properties=GOLD_PROPS,
        cluster_by=[cfg["key"]],
    )
    @dp.expect_or_fail("unique_not_null_key", f"{cfg['key']} IS NOT NULL")
    def build():
        df = silver(cfg["source"])
        for old, new in cfg.get("rename", {}).items():
            df = df.withColumnRenamed(old, new)
        return with_unknown_member(df, cfg["key"])

    return build


for _dim, _cfg in SIMPLE_DIMENSIONS.items():
    register_simple_dimension(_dim, _cfg)


# =====================================================
# DIM_DATE (generated calendar)
# =====================================================

@dp.materialized_view(
    name=f"{GOLD}.dim_date",
    comment="Calendar dimension (grain: one row per day). date_key = yyyyMMdd",
    table_properties=GOLD_PROPS,
)
def dim_date():
    days = spark.range(1).select(
        F.explode(F.sequence(F.to_date(F.lit(DATE_DIM_START)),
                             F.to_date(F.lit(DATE_DIM_END)))).alias("date")
    )
    calendar = days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("date"),
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMMM").alias("month_name"),
        F.weekofyear("date").alias("week_of_year"),
        F.dayofmonth("date").alias("day_of_month"),
        F.dayofweek("date").alias("day_of_week"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        F.date_format("date", "yyyy-MM").alias("year_month"),
        # Indian financial year (April - March), e.g. FY2026-27
        F.when(F.month("date") >= 4,
               F.concat(F.lit("FY"), F.year("date"), F.lit("-"),
                        F.lpad(((F.year("date") + 1) % 100).cast("string"), 2, "0")))
         .otherwise(F.concat(F.lit("FY"), F.year("date") - 1, F.lit("-"),
                             F.lpad((F.year("date") % 100).cast("string"), 2, "0")))
         .alias("financial_year"),
    )
    return with_unknown_member(calendar, "date_key")


# =====================================================
# DIM_CUSTOMER (customer + latest KYC + latest credit score)
# =====================================================

@dp.materialized_view(
    name=f"{GOLD}.dim_customer",
    comment="Customer dimension enriched with latest KYC status and latest credit score "
            "(grain: one row per customer_id). PAN is masked.",
    table_properties=GOLD_PROPS,
    cluster_by=["customer_id"],
    # phone / email carry a UC column mask (full value only for group bfsi_pii_readers)
    schema=f"""
        customer_id INT, customer_name STRING, gender STRING, date_of_birth DATE,
        phone STRING MASK {PII_MASK}, email STRING MASK {PII_MASK}, pan_masked STRING,
        customer_city STRING, customer_state STRING, pincode STRING, customer_since TIMESTAMP,
        kyc_document_type STRING, kyc_status STRING, kyc_verified_on TIMESTAMP,
        credit_score INT, credit_score_band STRING, credit_score_provider STRING,
        credit_scored_on TIMESTAMP
    """,
)
@dp.expect_or_fail("customer_id_not_null", "customer_id IS NOT NULL")
def dim_customer():
    customers = silver("customers")

    latest_kyc = (
        silver("kyc_records")
        .withColumn("_rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.col("verified_on").desc_nulls_last(),
                                                       F.col("kyc_id").desc())))
        .filter("_rn = 1")
        .select("customer_id",
                F.col("document_type").alias("kyc_document_type"),
                F.col("verification_status").alias("kyc_status"),
                F.col("verified_on").alias("kyc_verified_on"))
    )

    latest_score = (
        silver("credit_scores")
        .withColumn("_rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.col("scored_on").desc_nulls_last(),
                                                       F.col("score_id").desc())))
        .filter("_rn = 1")
        .select("customer_id",
                F.col("score").alias("credit_score"),
                F.col("provider").alias("credit_score_provider"),
                F.col("scored_on").alias("credit_scored_on"))
    )

    current = (
        customers
        .join(latest_kyc, "customer_id", "left")
        .join(latest_score, "customer_id", "left")
        .select(
            "customer_id",
            F.col("full_name").alias("customer_name"),
            "gender",
            F.to_date("date_of_birth").alias("date_of_birth"),
            "phone",
            "email",
            F.concat(F.lit("XXXXXX"), F.substring("pan_number", -4, 4)).alias("pan_masked"),
            F.col("city").alias("customer_city"),
            F.col("state").alias("customer_state"),
            "pincode",
            F.col("created_at").alias("customer_since"),
            "kyc_document_type",
            F.coalesce("kyc_status", F.lit("Not Available")).alias("kyc_status"),
            "kyc_verified_on",
            "credit_score",
            F.when(F.col("credit_score") >= 750, "Excellent")
             .when(F.col("credit_score") >= 700, "Good")
             .when(F.col("credit_score") >= 650, "Fair")
             .when(F.col("credit_score").isNotNull(), "Poor")
             .otherwise("Not Available").alias("credit_score_band"),
            "credit_score_provider",
            "credit_scored_on",
        )
    )
    return with_unknown_member(current, "customer_id")


# =====================================================
# DIM_ACCOUNT (account + product + home branch)
# =====================================================

@dp.materialized_view(
    name=f"{GOLD}.dim_account",
    comment="Account dimension with product and home-branch attributes (grain: one row per account_id)",
    table_properties=GOLD_PROPS,
    cluster_by=["account_id"],
)
@dp.expect_or_fail("account_id_not_null", "account_id IS NOT NULL")
def dim_account():
    accounts = silver("accounts")
    products = silver("products").select(
        "product_id", "product_name",
        F.col("category").alias("product_category"),
        F.col("annual_rate").alias("product_annual_rate"))
    branches = silver("branches").select(
        "branch_id", "branch_name",
        F.col("city").alias("branch_city"), F.col("state").alias("branch_state"))

    current = (
        accounts
        .join(products, "product_id", "left")
        .join(branches, "branch_id", "left")
        .select(
            "account_id", "account_number", "customer_id", "branch_id", "product_id",
            "account_type",
            F.col("status").alias("account_status"),
            F.col("opened_on").alias("account_opened_on"),
            F.col("balance").alias("current_balance"),
            "product_name", "product_category", "product_annual_rate",
            "branch_name", "branch_city", "branch_state",
        )
    )
    return with_unknown_member(current, "account_id")


# =====================================================
# DIM_CARD
# =====================================================

@dp.materialized_view(
    name=f"{GOLD}.dim_card",
    comment="Card dimension (grain: one row per card_id); card number is tokenised at source",
    table_properties=GOLD_PROPS,
    cluster_by=["card_id"],
)
@dp.expect_or_fail("card_id_not_null", "card_id IS NOT NULL")
def dim_card():
    return with_unknown_member(silver("cards").select(
        "card_id", "customer_id", "account_id", "card_token", "card_type", "network",
        F.col("status").alias("card_status"),
        F.col("issued_on").alias("card_issued_on"),
    ), "card_id")


# =====================================================
# SCD TYPE 2 DIMENSIONS (history from silver.<t>_history)
#   effective_from / effective_to : validity window (source file timestamp)
#   is_current                    : TRUE for the open version
#   Direct PII (phone, email, PAN) is intentionally not exposed in history.
# =====================================================

def _scd2_columns(key):
    start = F.col("__START_AT._source_file_modified_at")
    end = F.col("__END_AT._source_file_modified_at")
    return [
        F.xxhash64(F.col(key), start).alias(f"{key.replace('_id', '')}_version_key"),
        start.alias("effective_from"),
        end.alias("effective_to"),
        F.col("__END_AT").isNull().alias("is_current"),
    ]


@dp.materialized_view(
    name=f"{GOLD}.dim_customer_history",
    comment="Customer dimension, SCD Type 2 (grain: one row per customer_id per version). "
            "Use for point-in-time analysis: effective_from <= t < coalesce(effective_to, inf).",
    table_properties={**GOLD_PROPS, "scd_type": "2"},
    cluster_by=["customer_id", "effective_from"],
)
@dp.expect_or_fail("customer_id_not_null", "customer_id IS NOT NULL")
def dim_customer_history():
    return spark.read.table(f"{CFG['targets']['catalog']}.{CFG['targets']['silver_schema']}.customers_history").select(
        *_scd2_columns("customer_id"),
        "customer_id",
        F.col("full_name").alias("customer_name"),
        "gender",
        F.col("city").alias("customer_city"),
        F.col("state").alias("customer_state"),
        "pincode",
    )


@dp.materialized_view(
    name=f"{GOLD}.dim_account_history",
    comment="Account dimension, SCD Type 2 (grain: one row per account_id per version); "
            "tracks status, product, branch and balance changes.",
    table_properties={**GOLD_PROPS, "scd_type": "2"},
    cluster_by=["account_id", "effective_from"],
)
@dp.expect_or_fail("account_id_not_null", "account_id IS NOT NULL")
def dim_account_history():
    return spark.read.table(f"{CFG['targets']['catalog']}.{CFG['targets']['silver_schema']}.accounts_history").select(
        *_scd2_columns("account_id"),
        "account_id", "customer_id", "branch_id", "product_id", "account_type",
        F.col("status").alias("account_status"),
        F.col("opened_on").alias("account_opened_on"),
        F.col("balance").alias("balance"),
    )
