"""
Gold layer - DATA QUALITY MONITORS (bfsi_data.gold.dq_*)

* dq_orphan_keys : per foreign-key relationship (config foreign_key_checks),
                   number of child rows whose key has no parent row.
* dq_freshness   : per silver table, latest processing time and lag vs SLA.

Expectations are WARN-only so a quality problem never blocks the pipeline;
violations show up in pipeline metrics and these tables can drive SQL alerts.
"""

from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.common import UNKNOWN_KEY, gold_schema, load_config, read_gold, silver_schema

CFG = load_config()
GOLD = gold_schema()
SILVER = silver_schema()
DQ_PROPS = {"quality": "gold", "layer": "data_quality"}


@dp.materialized_view(
    name=f"{GOLD}.dq_orphan_keys",
    comment="Referential-integrity check per FK relationship: child rows whose key is not in "
            "the parent (keys = -1 'Unknown' and NULL are reported separately as unresolved).",
    table_properties=DQ_PROPS,
)
@dp.expect("no_orphan_keys", "orphan_rows = 0")
def dq_orphan_keys():
    results = []
    for chk in CFG["foreign_key_checks"]:
        child = read_gold(chk["child"]).select(F.col(chk["fk"]).alias("fk"))
        parent = read_gold(chk["parent"]).select(F.col(chk["pk"]).alias("fk")).distinct()
        resolved = child.filter(F.col("fk").isNotNull() & (F.col("fk") != UNKNOWN_KEY))
        orphans = resolved.join(parent, "fk", "left_anti").agg(F.count(F.lit(1)).alias("orphan_rows"))
        totals = child.agg(
            F.count(F.lit(1)).alias("child_rows"),
            F.count_if(F.col("fk").isNull() | (F.col("fk") == UNKNOWN_KEY)).alias("unresolved_rows"),
        )
        results.append(
            totals.crossJoin(orphans).select(
                F.lit(chk["name"]).alias("check_name"),
                F.lit(f"{chk['child']}.{chk['fk']}").alias("child_column"),
                F.lit(f"{chk['parent']}.{chk['pk']}").alias("parent_column"),
                "child_rows", "unresolved_rows", "orphan_rows",
                F.current_timestamp().alias("checked_at"),
            )
        )
    return reduce(lambda a, b: a.unionByName(b), results)


@dp.materialized_view(
    name=f"{GOLD}.dq_freshness",
    comment="Freshness per silver table: latest source file / processing time and hours since "
            "last load vs freshness_sla_hours (config). Empty tables report is_stale = TRUE.",
    table_properties=DQ_PROPS,
)
@dp.expect("within_freshness_sla", "is_stale = FALSE")
def dq_freshness():
    sla = float(CFG["freshness_sla_hours"])
    results = []
    for table in CFG["silver_tables"]:
        df = spark.read.table(f"{SILVER}.{table}")
        results.append(df.agg(
            F.lit(table).alias("table_name"),
            F.count(F.lit(1)).alias("row_count"),
            F.max("_source_ingestion_date").alias("latest_ingestion_date"),
            F.max("_source_file_modified_at").alias("latest_source_change_at"),
            F.max("_silver_processed_at").alias("latest_processed_at"),
        ))
    hours = (F.unix_timestamp(F.current_timestamp())
             - F.unix_timestamp("latest_source_change_at")) / 3600
    return reduce(lambda a, b: a.unionByName(b), results).select(
        "*",
        F.round(hours, 2).alias("hours_since_source_change"),
        F.lit(sla).alias("sla_hours"),
        F.coalesce(hours > sla, F.lit(True)).alias("is_stale"),
        F.current_timestamp().alias("checked_at"),
    )
