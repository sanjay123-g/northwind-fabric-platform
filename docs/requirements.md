# Requirements summary: Northwind Cloud revenue intelligence platform

## Client
Northwind Cloud (fictitious B2B SaaS) sells annual subscriptions to mid-market customers in four regions:
North America West, North America East, EMEA, APAC. Prospects arrive through paid marketing, content and a
self-serve free trial. Sales works opportunities in a CRM, billing runs in a separate subscription system, and
product usage is captured as event telemetry.

## Problem
Leadership gets three different revenue numbers depending on who they ask. Marketing, sales and finance each
pull from their own system. Reports take days to reconcile, pipeline forecasts are not trusted, and nobody can
see which campaigns produce paying customers. There is no early warning when trial signups drop or when a
customer's usage falls off before renewal.

## Business requirements and delivery status
| # | Requirement | Status | What was delivered |
|---|---|---|---|
| 1 | One governed source of truth for revenue, pipeline, marketing spend and product usage | Met | Gold star schema and one semantic model |
| 2 | Daily refreshed reporting: funnel conversion, customer acquisition cost, pipeline velocity, net revenue retention, churn risk | Partial | Daily schedule and measures for win rate, CAC, pipeline velocity and quarterly NRR. No funnel or churn-risk measure, and no report pages |
| 3 | Near-real-time visibility of trial signups and product usage, with automated alerts | Not built | Extension: real-time ingestion |
| 4 | Regional reps see only their territory; deal amounts and cost data restricted | Partial | Row-level security and a deal-amount column restriction in the warehouse. Neither applies to the semantic model |
| 5 | Pipelines are reliable, observable and recoverable without manual data fixes | Partial | Rerunnable loads, failure paths and run logs. Failure paths were not exercised by a deliberate failure |
| 6 | Documentation for handover | Met | Case study, runbook, data dictionary, decision records |

## Success criteria and results
| Criterion | Result |
|---|---|
| Pipeline success rate of 99% or higher | Not measured over a test period |
| Data quality reported per table; bad rows quarantined | Met |
| Daily refresh within an agreed window | Full run about 15 minutes; no window was agreed |
| Query time improvement from OPTIMIZE and V-Order | Not measured |
| Reruns are idempotent | Verified for the Silver and Gold loads |

## Sources
| Source | Content | Type as built |
|---|---|---|
| Marketing | campaigns, ad spend, web sessions | batch files (CSV) |
| CRM | accounts, contacts, opportunities | batch snapshot files (CSV) |
| Billing | subscriptions, invoices with nested lines | batch files (JSON) |
| Product telemetry | usage events | batch files (Parquet) |

## Assumptions
- Source systems are simulated with synthetic data generated in Fabric.
- Capacity is a shared F64 trial; heavy jobs are batched.
- The trial expires around mid-December, so build and evidence capture finish before then.
