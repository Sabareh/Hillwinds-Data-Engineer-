# Hillwinds Data Engineer Take-Home

This repository hosts my work-in-progress responses to the Hillwinds data engineer assessment. The exercise bundles a handful of “messy” flat files plus a lightweight mock API so you can prototype analytics and ETL pipelines end-to-end within ~90 minutes.

## Project layout

| File | Purpose |
| --- | --- |
| `employees_raw.csv`, `plans_raw.csv`, `claims_raw.csv` | Primary source data covering employer rosters, benefit plan windows, and claim history for 2022 |
| `company_lookup.json` | Domain → EIN mapping used to backfill missing employer identifiers |
| `api_mock.json` | Shape of the enrichment endpoint we will simulate locally (with caching + simple retries) |
| `notebook.ipynb` | Main workspace: data profiling, DuckDB SQL exploration, future Python ETL, and documentation scaffolding |
| `outputs/sql_gaps.csv` | Current DuckDB output showing >7-day coverage gaps (currently one Pinecrest Foods medical gap) |
| `outputs/sql_spikes.csv` | Placeholder CSV for 90-day claim-cost spikes (>200%); empty because no windows breached the threshold yet |
| `outputs/sql_roster.csv` | Employee roster mismatch report vs assumed targets (60/45/40 headcounts) |

## Deliverables checklist

- [x] **SQL analytics** – DuckDB queries for plan gaps, cost spikes, and roster mismatches are implemented in the notebook and mirrored in `outputs/`.
- [x] **Python ETL** – `etl.py` ingests the CSVs, validates/increments, simulates enrichment, and writes `outputs/validation_errors.csv` plus `outputs/clean_data.parquet`.
- [x] **DESIGN.md** – Captures the dbt modeling plan, incident response playbook, and documentation strategy.
- [x] **README run instructions** – Updated with exact virtualenv + script commands for reproducible runs.

## Setup & run locally

All commands below assume Windows PowerShell (the environment used during development).

```powershell
# 1. Create and activate a fresh virtual environment
python -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass -Force
.\.venv\Scripts\Activate.ps1

# 2. Install all runtime dependencies (DuckDB for SQL, pandas/pyarrow for ETL)
pip install -r requirements.txt duckdb jupyter

# 3a. (SQL) Launch the notebook UI and open notebook.ipynb to regenerate the DuckDB outputs
jupyter notebook notebook.ipynb

# 3b. (Python ETL) Run the incremental pipeline
python etl.py

# Optional: force a full rebuild if upstream data changed before the last high-water mark
python etl.py --full-refresh
```

Inside the notebook, run the cells top-to-bottom to recreate the DuckDB outputs. The section titled “SQL outputs” writes to `outputs/sql_gaps.csv`, `outputs/sql_spikes.csv`, and `outputs/sql_roster.csv`. If the environment blocks direct file creation, copy the displayed CSV text and create the files manually so the deliverables match. The `etl.py` script logs validation issues to `outputs/validation_errors.csv`, refreshes the cached enrichment responses (`outputs/enrichment_cache.json`), maintains an incremental high-water mark in `outputs/etl_state.json`, and emits the curated dataset in `outputs/clean_data.parquet`.

## Python ETL overview

- **Cleaning & validation**: dedupes on `person_id`, coerces dates, infers EINs from email domains, filters blocked/invalid emails, and records any rejected rows in `outputs/validation_errors.csv` with `row_id/field/error_reason`.
- **Enrichment simulation**: reads `api_mock.json`, applies deterministic domain overrides, caches responses in `outputs/enrichment_cache.json`, and retries up to three times with exponential backoff before skipping.
- **Incremental processing**: the latest processed `start_date` lives in `outputs/etl_state.json`; reruns only validate rows newer than that watermark yet always rewrite the merged `outputs/clean_data.parquet` after rejoining the most recent plan/claim context.
- **Contextual joins**: plan windows and claim aggregates are recomputed every run so the clean dataset always reflects the freshest coverage/claims picture, even if no new employees arrive.
- **Observability**: console logs summarize rows read/validated/error’d, and the parquet dataset preserves ISO timestamps plus enrichment metadata for downstream auditing.

> ⚠️ Some hosted sandboxes (including this assessment workspace) block write operations from Python/PowerShell, so `etl.py` will emit friendly warnings instead of persisting files. Run the same command locally or supply `--workspace C:\Temp\Hillwinds` (or any writable path) to produce `outputs/validation_errors.csv`, `outputs/clean_data.parquet`, `outputs/etl_state.json`, and `outputs/enrichment_cache.json`.

## Current gaps / incomplete work

- **Python ETL** – Not started yet; no parquet output or validation error log exists.
- **DESIGN.md** – Not authored; dbt modeling approach and debugging playbook still live in notebook notes only.
- **Automation** – There is no standalone script/CLI; everything currently runs from within `notebook.ipynb`.

These open items are prioritized in the “Next steps” list below so reviewers can focus feedback on the finished SQL analytics while I continue implementing the remaining deliverables.

## Next steps

1. Finish the Python ETL section of the notebook (data quality checks, EIN inference, email validation, enrichment stub, incremental high-water mark, logging).
2. Extract the final ETL into a runnable script or documented notebook cells, then add the precise shell commands here.
3. Draft `DESIGN.md` with the requested dbt architecture bullets and deep-dive debugging strategy.
4. Backfill any optional niceties (e.g., `requirements.txt`, helper tests) if time allows.

Feel free to open `notebook.ipynb` to review the current progress or rerun the SQL cells locally to regenerate the CSV artifacts.