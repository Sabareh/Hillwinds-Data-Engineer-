# DESIGN

## dbt Modeling Blueprint
- **stg_employees / stg_plans / stg_claims / stg_enrichment**: Raw ingests with column hygiene (naming, typing, ISO dates, normalized EINs) plus lightweight QA tests (not null, accepted values) and source freshness tolerances (<24h drift).
- **int_employer_dim**: Merge employees with enrichment & company lookup to expose one row per EIN, latest headcount/title rollups, and data stewarding metadata (first/last seen timestamps, source reliability flags).
- **int_plan_coverage**: Deduplicate plan timelines, stitch overlapping windows per `company_ein + plan_type`, surface gaps/overlaps, and retain latest carrier attribution for downstream facts.
- **int_claims_agg**: Daily claim grain with 90-day rolling cost metrics, percentile ranks, and anomaly z-scores to drive spike detection while avoiding fan-out in the fact model.
- **fct_employee_roster**: Slowly changing dimension (type 2) keyed by `person_id` capturing job/title history, EIN, enrichment attributes, validation flags, and plan eligibility snapshot from `int_plan_coverage`.
- **fct_claim_costs**: Event grain fact that joins `int_claims_agg` to coverage & roster keys, surfaces prior/current 90-day windows, and exposes severity tiers used in the SQL output deliverables.
- **dbt exposures + metrics layer**: Document downstream consumers (Looker dashboard, CSV extracts) and centralize metrics like `employee_headcount` or `claim_cost_90d` for semantic consistency.

## Incremental + Testing Strategy
- Favor `incremental (merge)` materializations with surrogate keys (`person_id`, `company_ein`, `service_date`) and predicates on `updated_at`/`start_date` to scan only new slices while still updating late-arriving corrections.
- Use hashed natural keys (`person_id || start_date`) to detect upstream duplicate feeds; when hashes change, trigger a soft-delete/merge branch that retains history yet avoids double counting.
- Layer tests: schema (not null, unique, accepted values), relationship tests between staging/intermediate models, and `dbt-expectations` style distribution checks (e.g., claim amount percentiles, headcount ranges).
- Configure freshness + anomaly packages (Elementary/dbt-artifacts) so stale sources or volume spikes alert before dashboards break; persist run artifacts for at least 30 days for RCA.
- Incremental safety nets: `is_incremental()` blocks that backfill a configurable trailing window (e.g., last 7 days) to capture late updates, plus `dbt clone`-based dry runs before promoting to prod.

## Documentation & Knowledge Sharing
- **README**: top-level environment + one-command run instructions kept in sync with the ETL/SQL/dbt entry points; include assumptions, data contracts, and SLA summary.
- **DESIGN.md (this file)**: dbt architecture, operational runbooks, and debugging heuristics; updated alongside any model or orchestration change.
- **Data dictionary**: auto-generate via `dbt docs generate` and host in the repo (`site/` or published HTML) so analysts can self-serve column definitions, tests, and lineage.
- **Runbook snippets**: embed step-by-step recovery tasks (rerun incremental model, backfill window, clear cache) directly in relevant modules plus short Loom/GIF walkthroughs for onboarding.
- **Changelog + ADRs**: lightweight architectural decision records capturing trade-offs (e.g., why parquet high-water mark vs. full reload) to preserve context for future maintainers.

## Debugging & Incident Response Playbook
- **Likely root causes**: explosive row growth (20M/day) can thrash the warehouse when partitions aren’t pruned, surrogate keys explode due to upstream duplicates, or new logic (e.g., broadened joins) multiplies row counts so snapshots balloon despite passing basic tests.
- **First 30 minutes**: (1) freeze downstream publishes; (2) inspect warehouse utilization + queue depth; (3) compare last good vs. bad run artifacts (rows written, timing) via dbt Cloud/Elementary; (4) sample raw feed deltas with DuckDB to confirm volume/shape; (5) rerun the slow model in dev with `log_level: debug` and `--profile prod` to reproduce.
- **Isolation tactics**: leverage dbt artifacts to check node-level timings, enable query plan visualization (partition pruning, broadcast joins), and validate business logic with targeted SQL spot checks (e.g., recompute 90-day costs for a single EIN outside dbt).
- **Detecting silent logic errors**: add reconciliation queries (totals vs. source of truth), custom data diff tests (previous run vs. current), and monitor KPI deltas (headcount, claims) with alert thresholds tighter than dbt schema tests.
- **Guardrails**: enforce upper bounds on incremental batch size (`abort_threshold`), add row-level sampling assertions, partition large tables by event_date+EIN, and autoscale warehouse size before SLA hours. Roll back via `dbt build --select state:modified` after pinning a hotfix branch, then schedule a retrospective to document the regression and preventive actions.
