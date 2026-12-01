# 004: Gold layer design (DRAFT, analysis only, nothing built)

Status: draft for review on 2026-11-27 or 2026-11-28. Decisions below are marked OPEN until the owner decides.
Evidence read: docs/requirements.md, docs/architecture.md, contracts/silver_contracts.json, the SCD2 cell in
silver/nb_silver_load.ipynb, and the Silver audit counts from 2026-11-26.
Not read: actual data values (for example which currencies exist, how many NULLs). Tags: [Certain] seen in a file,
[Likely] strong inference, [Guessing] needs a check first.

## How the options were chosen
Start from the metrics the requirements name (funnel conversion, CAC, pipeline velocity, net revenue retention,
churn risk), find the lowest grain each one needs, then check that grain against what Silver actually holds and the
shared trial capacity. A finer grain is proposed only where a named requirement needs it.

## Findings (what the data says, and why it matters)

F1. Subscriptions hold only the current state. [Certain]
Columns: plan, seats, billing_cadence, start_date, status, last_change_type, last_change_date. No price, no end
date, one row per subscription (latest modified_at wins).
Consequence: month-by-month MRR history cannot be rebuilt from subscriptions. Monthly revenue has to come from
invoices (period_start, period_end, total_amount, subscription_id).

F2. Invoices carry a currency and a billing period. [Certain]
Consequence: summing total_amount across currencies is wrong without conversion. And "revenue" has three honest
definitions: billed (invoice_date), recognised (spread across period_start to period_end), and recurring (MRR).
Finance, sales and marketing quoting different numbers may be exactly this. Gold has to state which one each
measure uses.

F3. Accounts, contacts and opportunities are snapshots (snapshot_date is part of the key). [Certain]
Consequence: opportunity stage history exists, so pipeline velocity (days between stages) and a stage-by-month
view are possible. Account changes are only visible at snapshot frequency, so SCD2 valid_from is as precise as the
snapshot interval, not the real change date. [Likely]

F4. Churn is derivable from the SCD2 history. [Likely]
account_status moves between active, churned, trial and free. A churn event is a transition in slv_account_history.
Churn risk (usage falling before renewal) joins that to the usage fact.

F5. Usage has late events. [Certain]
The contract plants about 2 percent of events arriving after their own day (is_late). A daily usage rollup built
once will be wrong for earlier days. Gold must re-aggregate affected days (a lookback window or "days touched by
the new batch"), and the load must stay idempotent (requirement: reruns give identical results).

F6. Quarantine changes what Gold totals mean. [Certain]
Quarantined on 2026-11-26: invoices 1,109 of 40,511 (2.7%), subscriptions 727 of 14,702 (4.9%), usage events
82,946 of 4,921,393 (1.7%), opportunities 362 of 34,364 (1.1%). Gold revenue will sit below the billing source by
the quarantined amount unless Gold reconciles to Silver plus quarantine and documents the gap.

F7. Territory cannot be derived from the data. [Certain]
Requirement 4 names four regions (NA West, NA East, EMEA, APAC). Accounts have country (CA, US, UK, DE, AU, IN)
and owner (owner_a to owner_e). Country cannot split the US into East and West. The architecture also lists a
sales rep dimension, which is probably owner.

F8. Two different label sets that must not be merged. [Certain]
accounts.tier = Free, Pro, Enterprise. subscriptions.plan = Starter, Team, Business, Enterprise. Tier is an
account attribute (SCD2). Plan belongs in the product dimension.

F9. Attribution is already partly in the data. [Certain]
accounts.acquisition_campaign_id gives first-touch attribution. web_sessions has utm_campaign (a name, not
campaign_id, so a mapping is needed) and account_id. CAC can be spend per campaign divided by new paying
accounts with that acquisition_campaign_id.

F10. The top of the funnel is not in Gold. [Certain]
Trial signup events go to the Eventhouse (architecture). Funnel conversion therefore spans Eventhouse and Gold, and
the semantic model must combine them or the funnel starts at web sessions.

F11. Gold will read Silver through the SQL analytics endpoint. [Likely]
That endpoint can lag behind fresh Delta writes. If Gold runs straight after the Silver notebook, it may read
stale Silver. Verify in the docs and add a sync or wait step before building the orchestration.

## Decisions (OPEN). My lean is a suggestion, the call is the owner's.

D1. Usage grain.
 a. Daily per account (lean). Meets churn risk and trends, small, handles late events by re-aggregating days.
 b. Daily per account and event_type. Adds feature-level analysis, a few times more rows.
 c. Raw event. Allows drill-down, 4.8M rows, no named requirement needs it. Raw stays in Silver either way.
 Measures to keep with (a): event count, total quantity, distinct users.

D2. Revenue facts.
 a. fact_invoice_line at line grain (lean), plus a monthly recognised-revenue view spread over the billing period.
    Ties to finance and supports a reconciliation to Silver.
 b. Invoice header only. Simpler, loses product detail.
 c. Subscription snapshot MRR. Not possible from this data (F1) without a plan price table.
 Also needed: a currency decision (single reporting currency with a rate table, or restrict to one currency).

D3. Pipeline.
 a. Opportunity periodic snapshot (lean), one row per opportunity per snapshot, matching the source. Velocity and
    stage history come from it.
 b. Accumulating snapshot, one row per opportunity with a date per stage. Better for velocity, needs the stage
    dates derived from snapshots.

D4. Territory for row-level security.
 a. Lookup table country to region, with a rule for the US split (needs a business decision).
 b. Lookup table owner to region. Matches "sales reps see their own territory".
 c. Redefine to three regions from country. Changes the stated requirement.

D5. Attribution and funnel.
 a. First-touch through acquisition_campaign_id (lean for CAC). Simple, uses data already there.
 b. Add session-based touches via utm_campaign. More work, needs the name-to-id mapping.

D6. How Gold loads.
 a. Full rebuild of small dimensions and facts each run; delete-and-insert by date window for large facts (lean).
    Idempotent by design.
 b. MERGE for everything. More logic, more places to break.

## Dimensions proposed
dim_account (SCD2 from slv_account_history, with the D4 territory), dim_date, dim_campaign, dim_product (plan,
billing_cadence), dim_sales_rep (owner). A -1 "unknown" member in each dimension for facts with a missing key
(for example sessions without an account).

## Not verified, check before building
- The currency values in invoices, and whether the subscription contract has more columns than I listed.
- Whether web_sessions.account_id is mostly NULL (anonymous visitors).
- How often account snapshots are taken.
- The SQL analytics endpoint lag behaviour (F11).

## Update 2026-11-29: profiling results, corrections and decisions taken

Profiled in lh_silver (SQL analytics endpoint). Results:
- invoices.currency: USD only (39,402). No currency conversion needed. [Certain]
- invoices.status: paid 35,841, open 1,723, past_due 1,424, void 414. Void is excluded from revenue. [Certain]
- subscriptions.billing_cadence: monthly 9,645, annual 4,330. Invoice periods average 29.5 days (monthly,
  35,072 invoices) and 364.0 days (annual, 4,330 invoices), so period_end looks inclusive. [Likely]
- subscriptions.last_change_type: 13,529 NULL, expansion 300, upgrade 89, contraction 57. Only the latest change,
  no amounts. subscriptions.status: active 13,009, cancelled 966. Only 21 of 966 cancelled rows have a
  last_change_date. [Certain]
- web_sessions.account_id: NULL 700,242 (70%), present 299,762. [Certain]
- accounts: 2 snapshot dates (2026-07-20, 2026-11-21). opportunities: 1 snapshot date (2026-11-21). [Certain]
- invoice_date range 2025-12-06 to 2026-11-21. [Certain]

Corrections (these supersede F3, F4 and D3 above):
- Opportunities have no stage history (one snapshot). Pipeline velocity uses created_date, close_date, amount and
  stage on one row per opportunity.
- SCD2 account history has at most two versions per account. The first version must be treated as valid from the
  beginning of time, because invoices from 2025-12-06 predate 2026-07-20.

Decisions taken (owner): D1 daily per account. D2 invoice line plus monthly recognised revenue (void excluded,
USD, period_end treated as inclusive). D4 owner-to-region lookup. Churn date = last invoice period_end of a
cancelled subscription.
Defaults applied by Claude so the build could proceed (change on request): D3 one row per opportunity; D5
first-touch via acquisition_campaign_id; D6 full rebuild of dimensions and delete-and-insert by date window for
large facts.

Known risk, not checked: subscriptions that started before 2025-12-06 may have invoices missing on the left edge,
which would understate early-month revenue. The Silver-to-Gold reconciliation is where this would show.

## Update 2026-11-29 (later): D6 changed, load procedure proven

- D6 final: dimensions are MERGEd (surrogate keys stay stable); the seven fact tables are fully deleted and reloaded from Silver inside one transaction. Reason: the whole build runs in about 20-25 seconds, so a windowed delete-and-insert only adds complexity and would have to handle late usage events, which a full reload handles for free. Revisit if volume grows.
- Implemented as gold.usp_load_gold (sql/03_gold_load_procedure.sql). It logs 12 reconciliation checks per run to ctl.gold_reconciliation (run_id, run_ts).
- dim_account gained source_valid_from (the Silver version start) as part of its natural key, so the MERGE can match versions without touching surrogate keys.
- Proof: two runs gave identical row counts and identical dimension key sums (idempotent, stable keys). All "(expect 0)" checks were 0 in both runs; recognised revenue minus billed line amount = -0.22 (rounding from 4-decimal monthly spreading).
- Fabric IDENTITY keys are unique BIGINTs that start from a very large base (about 5.99e18 observed), counting up within a block. Sum them as DECIMAL(38,0); BIGINT SUM overflows. Do not use them for display or ordering.
