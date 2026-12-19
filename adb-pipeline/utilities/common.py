"""
Shared helpers for the BFSI pipeline (silver + gold).

Imported by pipeline source files as `from utilities.common import ...`
(the pipeline root_path is on sys.path). This module defines NO datasets.
"""

import json
import os
from functools import lru_cache

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, StringType

_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_CONFIG_PATH = os.path.join(_ROOT, "config", "pipeline_config.json")

# -----------------------------------------------------
# Config
# -----------------------------------------------------

@lru_cache(maxsize=1)
def load_config():
    """Pipeline config (table registry, dimensions, checks) from config/pipeline_config.json."""
    with open(_CONFIG_PATH, "r", encoding="utf-8") as fh:
        return json.load(fh)


def _spark():
    return SparkSession.getActiveSession()


def silver_schema():
    t = load_config()["targets"]
    return f"{t['catalog']}.{t['silver_schema']}"


def gold_schema():
    t = load_config()["targets"]
    return f"{t['catalog']}.{t['gold_schema']}"


def source_base_path():
    s = load_config()["source"]
    return (f"abfss://{s['container']}@{s['storage_account']}.dfs.core.windows.net/"
            f"source_system={s['source_system']}/schema={s['source_schema']}")


# -----------------------------------------------------
# Readers
# -----------------------------------------------------

def read_silver(table_name, business_only=True):
    """Batch read of a silver table; drops '_'-prefixed technical columns by default."""
    df = _spark().read.table(f"{silver_schema()}.{table_name}")
    if business_only:
        df = df.select([c for c in df.columns if not c.startswith("_")])
    return df


def read_gold(name):
    return _spark().read.table(f"{gold_schema()}.{name}")


# -----------------------------------------------------
# Cleansing / standardisation
# -----------------------------------------------------

TECHNICAL_COLUMNS = {"ingestion_date", "run_id", "_rescued_data"}
LOWER_CASE_COLUMNS = {"email"}
UPPER_CASE_COLUMNS = {"pan_number", "ifsc_code", "reference_code", "account_number"}
INITCAP_COLUMNS = {
    "status", "gender", "priority", "account_type", "card_type", "network",
    "transaction_type", "transaction_status", "claim_status", "payment_status",
    "order_status", "verification_status", "policy_type", "loan_type",
    "investment_type", "risk_profile", "document_type", "category", "city", "state",
}
RATE_COLUMNS = {"annual_rate"}
MONEY_PRECISION = DecimalType(18, 2)
RATE_PRECISION = DecimalType(9, 4)


def standardize_columns(df):
    """Trim strings, blank -> NULL, normalise casing, right-size decimals."""
    exprs = []
    for field in df.schema.fields:
        name, dtype = field.name, field.dataType
        c = F.col(f"`{name}`")
        if name in TECHNICAL_COLUMNS or name.startswith("_"):
            exprs.append(c)
            continue
        if isinstance(dtype, StringType):
            c = F.trim(c)
            c = F.when(c == "", None).otherwise(c)
            if name in LOWER_CASE_COLUMNS:
                c = F.lower(c)
            elif name in UPPER_CASE_COLUMNS:
                c = F.upper(c)
            elif name in INITCAP_COLUMNS:
                c = F.initcap(c)
        elif isinstance(dtype, DecimalType):
            c = c.cast(RATE_PRECISION if name in RATE_COLUMNS else MONEY_PRECISION)
        exprs.append(c.alias(name))
    return df.select(*exprs)


# -----------------------------------------------------
# Data quality helpers
# -----------------------------------------------------

def all_rules_pass(rules):
    """SQL boolean: every rule TRUE (NULL counts as failure, same as expectations)."""
    if not rules:
        return F.lit(True)
    cond = F.lit(True)
    for expr in rules.values():
        cond = cond & F.coalesce(F.expr(f"({expr})"), F.lit(False))
    return cond


def failed_rule_names(rules):
    """array<string> of rule names a row violates."""
    checks = [F.when(~F.coalesce(F.expr(f"({expr})"), F.lit(False)), F.lit(name))
              for name, expr in rules.items()]
    return F.filter(F.array(*checks), lambda x: x.isNotNull())


# -----------------------------------------------------
# Gold helpers
# -----------------------------------------------------

UNKNOWN_KEY = -1
UNKNOWN_LABEL = "Unknown"


def date_key(col_name):
    """yyyyMMdd integer key for gold.dim_date."""
    return F.date_format(F.col(col_name), "yyyyMMdd").cast("int")


def with_unknown_member(df, key):
    """Append the standard 'Unknown' member row (key = -1) to a dimension."""
    values = []
    for field in df.schema.fields:
        if field.name == key:
            v = F.lit(UNKNOWN_KEY).cast(field.dataType)
        elif isinstance(field.dataType, StringType):
            v = F.lit(UNKNOWN_LABEL)
        else:
            v = F.lit(None).cast(field.dataType)
        values.append(v.alias(field.name))
    unknown = _spark().range(1).select(*values)
    return df.unionByName(unknown)


def resolve_fk(col_name):
    """Fact foreign key with -1 default so it always joins to a dimension row."""
    return F.coalesce(F.col(col_name), F.lit(UNKNOWN_KEY)).alias(col_name)
