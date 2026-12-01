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
# META     },
# META     "environment": {}
# META   }
# META }

# PARAMETERS CELL ********************

source_name = "all"
landing_path = ""
file_format = ""
target_table = ""
batch_id = "manual"
watermark_start = ""
watermark_end = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# Load landing files into Bronze: full overwrite when run by hand, only new files appended when the pipeline passes a watermark
from pyspark.sql import functions as F

NOTEBOOK_SOURCES = {
    "web_sessions": {"landing_path": "Files/landing/marketing/web_sessions", "file_format": "csv",  "target_table": "brz_web_sessions"},
    "invoices":     {"landing_path": "Files/landing/billing/invoices",       "file_format": "json", "target_table": "brz_invoices"},
}

print("Session time zone:", spark.conf.get("spark.sql.session.timeZone"))  # shows the time zone Spark uses to read the file-time filters below

def load_source(name, path, fmt, table, batch):
    reader = spark.read.format(fmt)
    if fmt == "csv":
        reader = reader.option("header", True).option("inferSchema", True)
    incremental = watermark_start != ""  # True only when the pipeline passed a watermark
    if incremental:
        reader = (reader.option("modifiedAfter", watermark_start[:19])    # only files modified after the last watermark
                        .option("modifiedBefore", watermark_end[:19]))    # and before this run started
    try:
        df = reader.load(path)
    except Exception as e:
        if incremental and "infer schema" in str(e):  # no new files means Spark has nothing to read the columns from
            print(f"{name}: no new files, nothing to load")
            return
        raise                                         # any other error is real, so let the run fail
    df = (df.withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.input_file_name())
            .withColumn("_batch_id", F.lit(batch)))
    mode = "append" if incremental else "overwrite"  # append keeps history, overwrite only for manual full reloads
    df.write.mode(mode).format("delta").saveAsTable(table)
    print(f"{name}: wrote {df.count()} rows to {table} ({mode})")

if source_name == "all":
    for name, cfg in NOTEBOOK_SOURCES.items():
        load_source(name, cfg["landing_path"], cfg["file_format"], cfg["target_table"], batch_id)
else:
    load_source(source_name, landing_path, file_format, target_table, batch_id)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
