# Troubleshooting: issues found and resolved after promotion to prod

The first promotion of the platform from nw-dev to nw-prod was treated as a test of the release process. Each issue below was found by inspecting the prod workspace or reading an activity error, and each one maps to a step in the post-deployment checklist in `docs/runbook.md` (decision 008).

| # | Symptom | Cause | Fix | Where to look |
|---|---|---|---|---|
| 1 | Prod notebook read Bronze from the dev lakehouse | The Bronze OneLake path was written into code with dev workspace and lakehouse ids; deployment rules change bindings, not strings in code | Resolve the lakehouse at runtime with `notebookutils.lakehouse.get("lh_bronze")` (decision 007) | Open the notebook in nw-prod and read the setup cell |
| 2 | Semantic model tables showed warnings and DAX returned "not a valid table" | A Direct Lake on OneLake model keeps the dev OneLake source address after deployment | Repoint the model to the prod warehouse with semantic link labs (`update_direct_lake_model_connection`, `use_sql_endpoint=False`), then refresh | Model view, DAX query view, TMDL expression |
| 3 | `nb_generate_data` would have written test data into dev | A `%%configure` cell pinned the default lakehouse to the dev workspace id | Remove the cell; the notebook uses the lakehouse attached in the workspace where it runs. Check the printed `abfss://` path starts with the prod workspace id | First output line of the notebook |
| 4 | Pipeline run failed at `lkp_sources` with `SqlFailedToConnect` | The deployed definition combined the prod warehouse id with the dev SQL endpoint server name | Re-select the warehouse and save the pipeline so the connection resolves to the prod endpoint | Click the red Failed status on the activity row |
| 5 | `refresh_silver_endpoint` was bound to the dev Silver endpoint | The activity kept the dev workspace and SQL endpoint ids | Required after deployment: select the prod `lh_silver` endpoint in the activity Settings | Edit JSON code on the pipeline; `workspaceId` and `sqlEndpointId` |
| 6 | The pipeline had nothing to ingest | Deployment copies table definitions, not rows: `ctl.source_config` and `ctl.watermark` were empty | Run `sql/06_seed_source_config.sql` once per environment | `SELECT COUNT(*)` on both tables |
| 7 | Source files were missing in prod landing | Data is not promoted | Run `nb_generate_data` in prod, then the pipeline | Row counts printed by the last notebook cell |

## Method that found these
1. Read the target workspace, not the deployment success message.
2. Open the activity error (the Failed status on the run row) and compare the identifiers in it with the target workspace.
3. Use Edit JSON code on the pipeline to search for workspace and item ids from the other environment.
4. Query the target warehouse for row counts before the first run.

## Reading a failed run
A pipeline stops at the first failed activity and the activities after it are skipped, so one failure can hide others that use the same connection. A successful status is also not proof of the right target: an activity bound to the other environment (issue 5) completes without error, which is why results are read inside the target workspace.

## At larger scale
A variable library per environment, `fabric-cicd` parameter files, and a scripted post-deployment step make these items repeatable without manual inspection.
