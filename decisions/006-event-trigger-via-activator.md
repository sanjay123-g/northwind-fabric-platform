# Decision 006: Event trigger via Activator

- A OneLake FileCreated rule on `lh_bronze` `Files/landing` starts `pl_bronze_ingest`, so new files do not wait for the 03:00 schedule.
- Only FileCreated is subscribed; other event types would fire the pipeline on deletes and renames.
- Proven once, then removed in this project, because the landing zone is simulated and the generator writes many files, which would start many runs.
- With a real source the rule would stay, and the pipeline would need protection against overlapping runs.
