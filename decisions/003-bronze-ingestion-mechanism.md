# 003 Bronze ingestion mechanism: pipeline Copy activity vs Copy job vs notebook
Status: DRAFT, to confirm and own before interviews.
Note: written after the Bronze build, when Copy job was raised as an alternative. Decision 002 chose
"copy into bronze" but did not compare the copy mechanisms; this record does.

## Context
Landing files (CSV, JSON, Parquet) must reach Bronze with audit columns (ingested time, source file, batch ID),
watermark-based incremental loads for the four large sources, per-source success/failure logging, and a
watermark we can query and show. Two sources (invoices, web_sessions) already load through a notebook.

## Options
1. Pipeline Copy activity, driven by a control table (ctl.source_config, ctl.watermark), routed per source
2. Copy job (native incremental copy of files by last-modified time, state managed by Copy job)
3. One Spark notebook for every source

## Decision (proposed)
Option 1 for Copy-loaded sources, with the notebook route kept for invoices and web_sessions.

## Why
Copy job can do incremental file copy, so this is a design choice, not a capability limit. The pipeline route
keeps the watermark in a table we own and can query, reset and report on; Copy job keeps its incremental state
internally. One pattern (Lookup watermark, load, Stored procedure saves watermark) is used for Copy and notebook
sources alike. Per-source logging and routing sit in the pipeline.

## Not verified
How much per-source routing and logging a Copy job gives compared with a pipeline. Whether Copy job could write
our audit columns exactly as built (its docs mention audit columns).

## Trade-offs
More to build and maintain than Copy job; for a plain source-to-lakehouse load with no custom logic, Copy job
is less work. Revisit if the sources grow and the control-table pattern becomes the maintenance burden.
