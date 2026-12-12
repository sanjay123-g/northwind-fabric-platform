# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "e55e5690-0fae-4f17-b97e-4fac3d3198f4",
# META       "default_lakehouse_name": "lh_silver",
# META       "default_lakehouse_workspace_id": "82b494dc-d048-486d-9dc1-61aed01f62a3",
# META       "known_lakehouses": [
# META         {
# META           "id": "e55e5690-0fae-4f17-b97e-4fac3d3198f4"
# META         }
# META       ]
# META     }
# META   }
# META }

# PARAMETERS CELL ********************

# PARAMETERS: Values the pipeline can override when it runs this notebook (this cell is tagged as the parameter cell).
source_name = "all"       # "all" loads every source; or a single source name such as "accounts"
batch_id = "manual"       # run identifier, stamped on every audit row
run_maintenance = True    # run OPTIMIZE on the Silver tables at the end

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# SETUP: Make the shared helper module importable, load its functions, define the contracts file path, and add the
# Bronze reader plus the Silver watermark helpers (they pick only the Bronze rows that arrived since the last Silver load).
import sys, json
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.append("/lakehouse/default/Files/config")                      # lets Python find silver_helpers.py
from silver_helpers import load_contract, validate_and_split, reconcile

CONTRACTS = "/lakehouse/default/Files/config/silver_contracts.json"     # the rulebook for all nine sources

# Bronze is not this notebook's default lakehouse, so read its tables directly from their OneLake path
_bronze_lh = notebookutils.lakehouse.get("lh_bronze")
BRONZE = f"abfss://{_bronze_lh['workspaceId']}@onelake.dfs.fabric.microsoft.com/{_bronze_lh['id']}/Tables/dbo"

def bronze(table_name):
    return spark.read.format("delta").load(f"{BRONZE}/{table_name}")   # load one Bronze Delta table as a DataFrame

INCREMENTAL = {"usage_events", "invoices", "ad_spend", "web_sessions"}   # the large sources that read only new Bronze rows; the others reload fully

# Control table in this lakehouse: one row per incremental source holding the newest Bronze _ingested_at already merged into Silver
spark.sql("""CREATE TABLE IF NOT EXISTS slv_watermark
             (source STRING, watermark_value STRING, last_batch_id STRING, updated_at TIMESTAMP) USING DELTA""")

def get_wm(source):
    r = spark.table("slv_watermark").filter(F.col("source") == source).first()   # this source's saved row, if any
    return r["watermark_value"] if r else None                                  # None = never loaded incrementally, so take everything

def set_wm(source, value, batch):
    (spark.createDataFrame([(source, value, batch)], "source string, watermark_value string, last_batch_id string")
          .withColumn("updated_at", F.current_timestamp())
          .createOrReplaceTempView("wm_new"))                                   # one-row table holding the new watermark
    spark.sql("""
        MERGE INTO slv_watermark t USING wm_new s ON t.source = s.source
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)                                                                        # update the source's row, or insert it the first time

ing_ts = F.expr("try_cast(_ingested_at as timestamp)")   # Bronze _ingested_at may be text (Copy) or a timestamp (notebook); this reads both

def bronze_slice(table_name, source):
    raw = bronze(table_name)
    upper = raw.agg(F.date_format(F.max(ing_ts), "yyyy-MM-dd HH:mm:ss.SSSSSS")).first()[0]   # newest ingest time in Bronze right now
    wm = get_wm(source)
    if upper is None or (wm is not None and upper <= wm):
        return None, None                                                        # nothing newer than the watermark
    s = raw.filter(ing_ts <= F.lit(upper).cast("timestamp"))                     # upper bound: rows landing mid-run wait for the next run
    if wm is not None:
        s = s.filter(ing_ts > F.lit(wm).cast("timestamp"))                       # lower bound: only rows after the last watermark
    return s, upper

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# WRITE FUNCTION: write_silver() merges a source's valid rows into its Silver table (update if the key
# exists, insert if not, so reruns do not duplicate) and saves its quarantined rows in slv_quarantine.
# Full-reload sources rebuild their quarantine rows each run; incremental sources only add new ones.
def write_silver(valid, quarantine, contract, incremental=False):
    table = contract["silver_table"]       # e.g. slv_accounts
    pk = contract["primary_key"]           # key columns that identify one row

    if not spark.catalog.tableExists(table):                      # first run only: create an empty table
        valid.limit(0).write.format("delta").saveAsTable(table)

    valid.createOrReplaceTempView("incoming")                     # name the good rows so SQL can read them
    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in pk)         # <=> is equals that treats NULL = NULL
    spark.sql(f"""
        MERGE INTO {table} t USING incoming s ON {on}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    if spark.catalog.tableExists("slv_quarantine") and not incremental:   # full reload: clear this source's old quarantine rows first
        spark.sql(f"DELETE FROM slv_quarantine WHERE source = '{contract['source']}'")
    quarantine.write.format("delta").mode("append").saveAsTable("slv_quarantine")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# LOAD SOURCES: For each source, read its Bronze rows (only the new ones for incremental sources), validate them,
# merge good rows into Silver, send bad rows to quarantine, reconcile row counts, save the new watermark, and
# record one row per source in slv_load_audit.
all_sources = list(json.load(open(CONTRACTS))["sources"])
to_run = all_sources if source_name == "all" else [source_name]

audit = []
for name in to_run:
    try:
        c = load_contract(CONTRACTS, name)                         # rules for this source
        incremental = name in INCREMENTAL                          # does this source load only new Bronze rows?
        if incremental:
            b, upper = bronze_slice(c["bronze_table"], name)       # new Bronze rows since the last watermark, and the new watermark value
            if b is None:                                          # nothing new: log it and move to the next source
                audit.append((batch_id, name, 0, 0, 0, True, "Succeeded", None))
                continue
        else:
            b = bronze(c["bronze_table"])                          # full reload: the whole Bronze table
        v, q = validate_and_split(b, c)                            # valid rows / quarantined rows
        write_silver(v, q, c, incremental)                         # merge valid, save quarantined
        r = reconcile(b, v, q)                                     # rows in must equal valid + quarantined
        if incremental and r["balanced"]:
            set_wm(name, upper, batch_id)                          # advance the watermark only after the write succeeded and the counts balanced
        audit.append((batch_id, name, r["rows_in"], r["rows_valid"], r["rows_quarantined"],
                      bool(r["balanced"]), "Succeeded", None))
    except Exception as e:
        audit.append((batch_id, name, None, None, None, None, "Failed", str(e)[:1000]))

audit_schema = ("batch_id string, source string, rows_in long, rows_valid long, rows_quarantined long, "
                "balanced boolean, status string, error_message string")
audit_df = spark.createDataFrame(audit, audit_schema).withColumn("loaded_at", F.current_timestamp())
audit_df.write.format("delta").mode("append").saveAsTable("slv_load_audit")   # append: a log keeps history
display(audit_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# INVOICE LINES: Split each invoice's nested `lines` array into one row per line item and merge them
# into slv_invoice_lines (key = invoice_id + line_id). Runs only when invoices were loaded.
if "invoices" in to_run:
    w = Window.partitionBy("invoice_id").orderBy(F.col("modified_at").desc_nulls_last())
    latest = bronze("brz_invoices").withColumn("rn", F.row_number().over(w)).filter("rn = 1")   # newest copy per invoice
    valid_ids = spark.table("slv_invoices").select("invoice_id").distinct()                          # validated invoices only

    lines = (latest
        .select("invoice_id", F.explode("lines").alias("l"))                 # one row per array element
        .select("invoice_id", "l.line_id", "l.product",
                F.col("l.quantity").cast("int").alias("quantity"),
                F.col("l.unit_price").alias("unit_price"),
                F.col("l.amount").alias("amount"),
                F.col("l.period_start").cast("date").alias("period_start"),
                F.col("l.period_end").cast("date").alias("period_end"))
        .join(valid_ids, "invoice_id", "inner"))

    if not spark.catalog.tableExists("slv_invoice_lines"):
        lines.limit(0).write.format("delta").saveAsTable("slv_invoice_lines")
    lines.createOrReplaceTempView("incoming_lines")
    spark.sql("""
        MERGE INTO slv_invoice_lines t USING incoming_lines s
        ON t.invoice_id <=> s.invoice_id AND t.line_id <=> s.line_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    print("slv_invoice_lines rows:", spark.table("slv_invoice_lines").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# SCD2 ACCOUNTS: Rebuild slv_account_history from the account snapshots. A new version row starts only
# when tier, account_status or owner changes. Runs only when accounts were loaded.
if "accounts" in to_run:
    tracked = ["tier", "account_status", "owner"]                           # attributes we keep history for
    w = Window.partitionBy("account_id").orderBy("snapshot_date")           # each account's snapshots in date order

    a = spark.table("slv_accounts")
    a = a.withColumn("_h", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked]), 256))
    a = (a.withColumn("_prev_h", F.lag("_h").over(w))                       # keep a snapshot if it is the first,
           .filter(F.col("_prev_h").isNull() | (F.col("_h") != F.col("_prev_h"))))   # or the fingerprint changed
    a = (a.withColumn("valid_from", F.col("snapshot_date"))
           .withColumn("valid_to", F.lead("snapshot_date").over(w))         # next version's start; NULL for the latest
           .withColumn("is_current", F.col("valid_to").isNull()))

    dim = a.select("account_id", "account_name", "industry", "country", "tier", "account_status",
                   "owner", "created_date", "acquisition_campaign_id", "valid_from", "valid_to", "is_current")
    dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("slv_account_history")
    print("slv_account_history rows:", spark.table("slv_account_history").count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FK CHECKS: Count orphan rows (child keys with no matching parent) for each relationship and save one
# row per relationship per run in slv_dq_results. Runs only on a full load.
def run_fk_checks(relationships, run_id):
    rows = []
    for child, ccol, parent, pcol in relationships:
        c = spark.table(child).filter(F.col(ccol).isNotNull())                  # child rows that have a key
        p = spark.table(parent).select(F.col(pcol).alias("_pk")).distinct()     # parent keys
        orphans = c.join(p, F.col(ccol) == F.col("_pk"), "left_anti").count()   # child rows with no parent
        rows.append((run_id, "fk_" + child + "_" + ccol, child, parent, c.count(), orphans))
    out = (spark.createDataFrame(rows, "run_id string, check_name string, child_table string, "
                                       "parent_table string, rows_checked long, orphan_rows long")
           .withColumn("checked_at", F.current_timestamp()))
    out.write.format("delta").mode("append").saveAsTable("slv_dq_results")      # append: a log keeps history
    return out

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
if source_name == "all":
    display(run_fk_checks(relationships, batch_id))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# MAINTENANCE: Compact small files in every Silver table with OPTIMIZE (VACUUM stays at the 7-day default
# and is not run here). Controlled by the run_maintenance parameter.
if run_maintenance:
    silver_tables = [t.name for t in spark.catalog.listTables() if t.name.startswith("slv_")]
    for t in silver_tables:
        spark.sql(f"OPTIMIZE {t}")
    print("optimized:", silver_tables)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# FINAL CHECK: Fail the notebook (so the pipeline run shows as failed) if any source failed or its row
# counts did not reconcile; details are in slv_load_audit for this batch_id.
bad = audit_df.filter("status != 'Succeeded' OR balanced = false").count()
if bad:
    raise Exception(f"{bad} source(s) failed or did not reconcile; see slv_load_audit for batch {batch_id}")
print("Silver load complete for batch", batch_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
