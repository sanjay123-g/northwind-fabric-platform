# Decision 007: Resolve the Bronze location at runtime instead of hardcoding it

Status: accepted; applied to the notebook code.

## Context
`nb_silver_load` reads Bronze by its OneLake path because Bronze is not the notebook's default lakehouse. The path was typed in with the dev workspace and lakehouse ids. After promotion to prod the notebook still pointed at dev Bronze, which was found by inspecting the prod notebook.

The same pattern appeared in `nb_generate_data`, whose `%%configure` cell named the dev workspace; removing the cell lets it use the lakehouse attached in the workspace where it runs.

## Options
1. Edit the path by hand in prod after each deployment.
2. Deployment rule: not possible. For notebooks the only rule type is the default lakehouse rule, which does not change strings in code.
3. Look the lakehouse up at runtime in the notebook.
4. Pass workspace and lakehouse ids as pipeline parameters, or use variable libraries or `fabric-cicd` configuration.

## Decision
Option 3: `notebookutils.lakehouse.get("lh_bronze")` resolves the lakehouse in the current workspace, and the path is built from its workspace id and item id.

## Why
It needs no pipeline change and no per-environment edit, and the notebook stays self-contained. Option 1 is error-prone on every release. Option 4 adds configuration to maintain; it is the next step if the number of environment-specific values grows.

## Consequences
The same notebook runs unchanged in dev and prod. The lookup depends on a lakehouse named `lh_bronze` existing in the workspace the notebook runs in.
