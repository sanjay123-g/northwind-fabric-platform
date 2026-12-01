# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "031b0202-314e-4fa8-a994-e2fccfc85bea",
# META       "default_lakehouse_name": "lh_bronze",
# META       "default_lakehouse_workspace_id": "82b494dc-d048-486d-9dc1-61aed01f62a3",
# META       "known_lakehouses": [
# META         {
# META           "id": "031b0202-314e-4fa8-a994-e2fccfc85bea"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# TEST: Load the Bronze accounts table, validate it against the accounts rules in the
# contracts file using the shared helpers, and print whether rows in = valid + quarantined.
# Read-only: nothing is written.
import sys
sys.path.append("/lakehouse/default/Files/config")
from silver_helpers import load_contract, validate_and_split, reconcile

contract = load_contract("/lakehouse/default/Files/config/silver_contracts.json", "accounts")
bronze = spark.table("brz_accounts")
valid, quarantine = validate_and_split(bronze, contract)
print(reconcile(bronze, valid, quarantine))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# WRITE: Defines write_silver(), which merges the valid rows into the Silver table
# (update if the key exists, insert if not, so reruns don't duplicate) and refreshes this
# source's failed rows in the shared slv_quarantine table. Then runs it for accounts.
def write_silver(valid, quarantine, contract):
    table = contract["silver_table"]
    pk = contract["primary_key"]

    if not spark.catalog.tableExists(table):
        valid.limit(0).write.format("delta").saveAsTable(table)

    valid.createOrReplaceTempView("incoming")
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in pk)
    spark.sql(f"""
        MERGE INTO {table} t USING incoming s ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    if spark.catalog.tableExists("slv_quarantine"):
        spark.sql(f"DELETE FROM slv_quarantine WHERE source = '{contract['source']}'")
    quarantine.write.format("delta").mode("append").saveAsTable("slv_quarantine")

write_silver(valid, quarantine, contract)
print(spark.table("slv_accounts").count(), spark.table("slv_quarantine").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# RUN ALL: Loops over every source in the contracts file. For each one it validates the
# Bronze table, merges the good rows into Silver, saves the bad rows to quarantine, and
# prints one summary line (a source that errors prints FAILED and the loop continues).
import json
CONTRACTS = "/lakehouse/default/Files/config/silver_contracts.json"
all_sources = list(json.load(open(CONTRACTS))["sources"])

for name in all_sources:
    try:
        c = load_contract(CONTRACTS, name)
        b = spark.table(c["bronze_table"])
        v, q = validate_and_split(b, c)
        write_silver(v, q, c)
        r = reconcile(b, v, q)
        print(name, "| in:", r["rows_in"], "| valid:", r["rows_valid"], "| quarantined:", r["rows_quarantined"],
              "| balanced:", r["balanced"], "| silver rows:", spark.table(c["silver_table"]).count(), r["quarantine_by_reason"])
    except Exception as e:
        print(name, "FAILED:", str(e)[:200])

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# INSPECT: Print the invoices Bronze schema and two sample rows, to see the nested `lines` array.
spark.table("brz_invoices").printSchema()
display(spark.table("brz_invoices").limit(2))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# INVOICE LINES: Split each invoice's nested `lines` array into one row per line item and merge
# them into slv_invoice_lines (key = invoice_id + line_id), so reruns don't duplicate.
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Duplicated invoices exist in Bronze, so keep only the newest copy of each invoice_id
w = Window.partitionBy("invoice_id").orderBy(F.col("modified_at").desc_nulls_last())
latest = spark.table("brz_invoices").withColumn("rn", F.row_number().over(w)).filter("rn = 1")

# Only invoices that passed validation (those in slv_invoices) get their lines kept
valid_ids = spark.table("slv_invoices").select("invoice_id").distinct()

lines = (latest
    .select("invoice_id", F.explode("lines").alias("l"))        # explode: one row per array element
    .select("invoice_id", "l.line_id", "l.product",             # l.x reaches into the struct
            F.col("l.quantity").cast("int").alias("quantity"),
            F.col("l.unit_price").alias("unit_price"),
            F.col("l.amount").alias("amount"),
            F.col("l.period_start").cast("date").alias("period_start"),
            F.col("l.period_end").cast("date").alias("period_end"))
    .join(valid_ids, "invoice_id", "inner"))                    # drops lines of quarantined invoices

# First run only: create the empty table with the right columns
if not spark.catalog.tableExists("slv_invoice_lines"):
    lines.limit(0).write.format("delta").saveAsTable("slv_invoice_lines")

# Upsert on (invoice_id, line_id): update if it exists, insert if new
lines.createOrReplaceTempView("incoming_lines")
spark.sql("""
    MERGE INTO slv_invoice_lines t USING incoming_lines s
    ON t.invoice_id <=> s.invoice_id AND t.line_id <=> s.line_id
    WHEN MATCHED THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
""")
print(spark.table("slv_invoice_lines").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FK CHECK: For each parent-child relationship, count child rows whose key has no match in the
# parent Silver table (orphans). Read-only: it only reports, nothing is changed.
from pyspark.sql import functions as F

# (child table, child key column, parent table, parent key column)
relationships = [
    ("slv_contacts",      "account_id",      "slv_accounts",      "account_id"),
    ("slv_opportunities", "account_id",      "slv_accounts",      "account_id"),
    ("slv_subscriptions", "account_id",      "slv_accounts",      "account_id"),
    ("slv_invoices",      "account_id",      "slv_accounts",      "account_id"),
    ("slv_invoices",      "subscription_id", "slv_subscriptions", "subscription_id"),
    ("slv_usage_events",  "account_id",      "slv_accounts",      "account_id"),
    ("slv_web_sessions",  "account_id",      "slv_accounts",      "account_id"),
    ("slv_ad_spend",      "campaign_id",     "slv_campaigns",     "campaign_id"),
]

for child, ccol, parent, pcol in relationships:
    try:
        c = spark.table(child).filter(F.col(ccol).isNotNull())             # ignore NULL keys (checked elsewhere)
        p = spark.table(parent).select(F.col(pcol).alias("_pk")).distinct()  # parent keys, one per key
        orphans = c.join(p, F.col(ccol) == F.col("_pk"), "left_anti").count()  # left_anti = child rows with no match
        print(child, ccol, "->", parent, "| checked:", c.count(), "| orphans:", orphans)
    except Exception as e:
        print(child, ccol, "SKIPPED:", str(e)[:100])                        # e.g. column name differs

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FK CHECK (saved): Runs the same orphan counts as cell 6, but writes one row per relationship
# per run into slv_dq_results, so data quality results are a queryable history.
from pyspark.sql import functions as F

def run_fk_checks(relationships, run_id="manual"):
    rows = []
    for child, ccol, parent, pcol in relationships:
        c = spark.table(child).filter(F.col(ccol).isNotNull())               # child rows with a key
        p = spark.table(parent).select(F.col(pcol).alias("_pk")).distinct()  # parent keys
        orphans = c.join(p, F.col(ccol) == F.col("_pk"), "left_anti").count()  # child rows with no parent
        rows.append((run_id, "fk_" + child + "_" + ccol, child, parent, c.count(), orphans))
    out = (spark.createDataFrame(rows, "run_id string, check_name string, child_table string, "
                                       "parent_table string, rows_checked long, orphan_rows long")
           .withColumn("checked_at", F.current_timestamp()))                 # stamp when the check ran
    out.write.format("delta").mode("append").saveAsTable("slv_dq_results")   # append = keep history
    return out

display(run_fk_checks(relationships))   # `relationships` is the list defined in cell 6

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# LATE DATA CHECK: Measure how many usage events arrived after the day they happened
# (event date earlier than ingest_date) and how many days late they are. Read-only.
from pyspark.sql import functions as F

# days_late = days between the day the event happened and the day we received it
u = (spark.table("slv_usage_events")
     .withColumn("days_late", F.datediff("ingest_date", F.to_date("event_ts"))))

late = u.filter("days_late > 0")                      # arrived on a later day than it happened
print("total:", u.count(), "| late:", late.count())
late.groupBy("days_late").count().orderBy("days_late").show(20)   # how many events per lateness

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# SCD2 PREP: See how accounts change across snapshots: row, account and snapshot counts, and how
# many accounts have more than one value over time for each attribute we might track. Read-only.
from pyspark.sql import functions as F

a = spark.table("slv_accounts")
print("rows:", a.count(),
      "| accounts:", a.select("account_id").distinct().count(),
      "| snapshots:", a.select("snapshot_date").distinct().count())

# For each attribute, count accounts whose value is not always the same (i.e. it changed at least once)
for col in ["tier", "account_status", "owner", "country", "industry"]:
    changed = (a.groupBy("account_id")
                .agg(F.countDistinct(col).alias("n"))     # how many different values this account has had
                .filter("n > 1").count())                  # more than 1 = it changed
    print(col, "-> accounts that changed:", changed)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# SCD2 ACCOUNTS: Build slv_account_history from the account snapshots. A new version row starts
# only when tier, account_status or owner changes; valid_from/valid_to/is_current mark each version.
from pyspark.sql import functions as F
from pyspark.sql.window import Window

tracked = ["tier", "account_status", "owner"]                      # attributes we keep history for
w = Window.partitionBy("account_id").orderBy("snapshot_date")      # each account's snapshots in date order

a = spark.table("slv_accounts")

# Fingerprint of the tracked values (NULL turned into a marker so NULL vs value counts as a change)
a = a.withColumn("_h", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256))

# Keep a snapshot only if it is the account's first, or its fingerprint differs from the previous one
a = (a.withColumn("_prev_h", F.lag("_h").over(w))
       .filter(F.col("_prev_h").isNull() | (F.col("_h") != F.col("_prev_h"))))

# Each kept row is a version: it starts at its snapshot_date and ends where the next version starts
a = (a.withColumn("valid_from", F.col("snapshot_date"))
       .withColumn("valid_to", F.lead("snapshot_date").over(w))    # next version's start; NULL for the latest
       .withColumn("is_current", F.col("valid_to").isNull()))

dim = a.select("account_id", "account_name", "industry", "country", "tier", "account_status",
               "owner", "created_date", "acquisition_campaign_id", "valid_from", "valid_to", "is_current")

# Full rebuild each run: same snapshots in, same history out (idempotent)
dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("slv_account_history")

h = spark.table("slv_account_history")
print("version rows:", h.count(),
      "| current rows:", h.filter("is_current").count(),
      "| accounts with more than one version:", h.groupBy("account_id").count().filter("count > 1").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# OPTIMIZE + VACUUM PREVIEW: For each Silver table, show file count and size before and after
# compaction (OPTIMIZE), then preview what VACUUM would delete (dry run, deletes nothing).

tables = ["slv_usage_events", "slv_web_sessions", "slv_invoices", "slv_accounts", "slv_account_history"]

def detail(t):
    # DESCRIBE DETAIL returns table metadata; we read the file count and total size from it
    d = spark.sql(f"DESCRIBE DETAIL {t}").select("numFiles", "sizeInBytes").first()
    return d["numFiles"], round(d["sizeInBytes"] / 1024 / 1024, 1)   # (files, size in MB)

for t in tables:
    before = detail(t)
    spark.sql(f"OPTIMIZE {t}")                                       # compact small files into larger ones
    after = detail(t)
    dry = spark.sql(f"VACUUM {t} DRY RUN").count()                   # files VACUUM would delete (default 7-day retention)
    print(t, "| files:", before[0], "->", after[0], "| MB:", before[1], "->", after[1], "| vacuum candidates:", dry)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# VACUUM DRY RUN: Show what VACUUM would delete for one table (deletes nothing).
spark.sql("VACUUM slv_usage_events DRY RUN").show(truncate=False)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# PARTITION TEST: Copy slv_usage_events into a test table partitioned by ingest_date, then compare
# file counts and the time of a one-day query on both tables. Test only; the copy is dropped afterwards.
import time
from pyspark.sql import functions as F

# Write the copy with one folder per ingest_date
(spark.table("slv_usage_events").write.format("delta").mode("overwrite")
      .partitionBy("ingest_date").option("overwriteSchema", "true")
      .saveAsTable("zz_usage_events_part_test"))

def files(t):
    return spark.sql(f"DESCRIBE DETAIL {t}").select("numFiles").first()[0]   # number of data files in the table

day = spark.table("slv_usage_events").agg(F.max("ingest_date")).first()[0]   # pick one day to query

def timed(t):
    start = time.time()
    n = spark.table(t).filter(F.col("ingest_date") == day).count()           # rows for that one day
    return n, round(time.time() - start, 2)                                   # (row count, seconds)

for t in ["slv_usage_events", "zz_usage_events_part_test"]:
    timed(t)                                  # warm-up run, not reported (first run includes startup cost)
    n, secs = timed(t)
    print(t, "| files:", files(t), "| rows for", day, ":", n, "| seconds:", secs)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# CLEANUP: Drop the partition test copy (test table only; slv_usage_events is not touched).
spark.sql("DROP TABLE IF EXISTS zz_usage_events_part_test")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
