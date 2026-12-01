# Screenshot and demo checklist (capture before the Fabric trial ends, about 2026-12-10)

Documentation is screenshots, not a video. Save images under `docs/screenshots/` and link them from the README and case study.

## Capture list
1. Pipeline `pl_bronze_ingest` canvas (all activities, six fail boxes) and one full successful run: Output pane and Monitor hub run history.
2. Pipeline schedule panel (daily 03:00 Pacific, active, end date 2026-12-10).
3. **Event trigger demo (deferred, do while capturing):** create the rule (`rule_landing_file_created`: OneLake FileCreated on `lh_bronze` `Files/landing`, action Run Pipeline `pl_bronze_ingest`), drop one small dummy file into `Files/landing`, screenshot the single triggered run in Monitor, then delete the rule so it cannot fire again. Do not run `nb_generate_data` while the rule exists (one run per file created; duplicate events are possible).
4. Failure-path / recovery test: the failed run showing the `fail_*` message with env, run_date and run_id, then the clean rerun.
5. Gold reconciliation results and the two idempotency runs (identical counts and key sums).
6. RLS test: region counts as ALL (4 regions, 52,712), as EMEA (EMEA only), and the restore to ALL.
7. Semantic model: model view (11 tables, 18 relationships), DAX validation results, refresh history, Promoted endorsement.
8. Lineage view of the workspace.
9. Phase 11: the SQL database project of `wh_gold` (downloaded from the warehouse ribbon, committed to `database_project/`), the deployment pipeline with the dev to prod stages, and the compare view before and after the promotion.

## Trial-end tasks
- Commit and push all repo changes with the architecture diagram in the README.
- Delete the personal access tokens `northwind-fabric-2` and `northwind-fabric`.
