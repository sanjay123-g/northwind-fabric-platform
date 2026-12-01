# Decision 005: Git for source control, deployment pipeline for promotion

- Git integration (feature branch, pull request, main) holds item definitions and gives history and review. A deployment pipeline moves items between workspaces and applies per-stage rules.
- Both are used: Git for change control in dev, `nw-pipeline` for dev to prod.
- Consequence: data is never promoted. Prod needs its own load, and lakehouse table schemas must exist before a warehouse that references them is deployed.
- Alternative not used: Branch out to a separate workspace per feature; Checkout new branch in the same workspace was enough for a single developer.
