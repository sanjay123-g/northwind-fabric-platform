# Decision 008: A post-deployment checklist for every promotion to prod

Status: accepted; applied in nw-prod.

## Context
A deployment pipeline copies item definitions between workspaces. It does not copy table rows, it does not rebind a Direct Lake on OneLake semantic model, and it does not change identifiers written inside code. The first promotion of the platform to prod surfaced four things that sit outside what a deployment carries.

## What was found and what was done
| Area | What a deployment does | What the prod environment needed |
|---|---|---|
| Control tables | Copies the table definitions of `ctl.source_config` and `ctl.watermark` | Seed rows: the nine sources and a starting watermark (`1900-01-01`, status `INIT`) per source. Script: `sql/06_seed_source_config.sql` |
| Semantic model | Copies the model; the OneLake source address stays that of dev | Repoint the model source to the prod `wh_gold` and refresh (semantic link labs, `update_direct_lake_model_connection` with `use_sql_endpoint=False`) |
| Notebook code | Copies the code as written | Resolve lakehouse and workspace ids at runtime (decision 007); `nb_generate_data` no longer pins its default lakehouse with `%%configure` |
| Schedule | Prod keeps its own daily 03:00 schedule | Confirm the schedule is the intended one after each deployment |

## Decision
Every promotion to prod ends with the checklist in `docs/runbook.md`, followed by one manual pipeline run that is checked inside nw-prod.

## Why
The checks turn promotion into a repeatable procedure. Each item was found by inspecting the target workspace, which is also why the final step is a run whose output is read in the target and not a deployment success message.

## At larger scale
Variable libraries, `fabric-cicd` parameter files and a scripted post-deployment step replace the manual items above. The checklist stays as the specification for that automation.
