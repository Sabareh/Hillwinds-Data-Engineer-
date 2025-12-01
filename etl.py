"""Python ETL pipeline for the Hillwinds take-home exercise.

The script ingests the three raw CSV sources, performs a focused
set of data quality rules, simulates a company enrichment API with
caching + retries, and emits two artifacts:
1. outputs/validation_errors.csv – rows that violated a rule
2. outputs/clean_data.parquet – curated, enriched records ready for analytics

The pipeline is incremental: reruns only process rows whose
`start_date` exceeds the stored high-water mark, but the final
parquet output always contains the merged history.
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, Iterable, List, Optional

import pandas as pd

EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
BLOCKED_EMAIL_DOMAINS = {"nowhere.com"}
STATE_FILENAME = "etl_state.json"
CACHE_FILENAME = "enrichment_cache.json"
VALIDATION_OUTPUT = "validation_errors.csv"
CLEAN_OUTPUT = "clean_data.parquet"
BASE_COLUMNS = [
    "person_id",
    "full_name",
    "title",
    "email",
    "email_domain",
    "company_ein",
    "company_name",
    "start_date",
    "start_date_iso",
    "notes_clean",
    "notes_flag",
    "enriched_industry",
    "enriched_revenue",
    "enriched_headcount",
    "enrichment_fetched_at",
    "record_processed_at",
]
PLAN_COLUMNS = ["plan_first_start", "plan_latest_end", "plan_types", "plan_carriers"]
CLAIM_COLUMNS = [
    "claims_total_amount",
    "claims_total_count",
    "claims_avg_amount",
    "claims_last_service_date",
]


@dataclass
class PipelineConfig:
    workspace: Path
    outputs_dir: Path
    company_lookup: Dict[str, str]
    api_sample_response: Dict[str, str]
    api_overrides: Dict[str, Dict[str, str]]
    state_path: Path
    cache_path: Path
    full_refresh: bool = False


class EnrichmentCache:  # simple JSON-backed cache for mock API payloads
    def __init__(self, cache_path: Path, sample_payload: Dict[str, str], overrides: Dict[str, Dict[str, str]]):
        self.cache_path = cache_path
        self.sample_payload = sample_payload
        self.overrides = overrides
        self.cache: Dict[str, Dict[str, str]] = {}
        if cache_path.exists():
            self.cache = json.loads(cache_path.read_text(encoding="utf-8"))
        self._dirty = False

    def fetch(self, domain: Optional[str]) -> Dict[str, str]:
        if not domain:
            return {}
        domain = domain.lower()
        if domain in self.cache:
            return self.cache[domain]

        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                payload = self._simulate_call(domain)
                payload["fetched_at"] = datetime.now(timezone.utc).isoformat()
                self.cache[domain] = payload
                self._dirty = True
                return payload
            except RuntimeError as exc:  # pragma: no cover - defensive branch
                logging.warning("Enrichment attempt %s for %s failed: %s", attempt, domain, exc)
                if attempt == max_attempts:
                    logging.error("Giving up on %s after %s attempts", domain, max_attempts)
                    return {}
                time.sleep(0.5 * attempt)  # simple exponential backoff
        return {}

    def _simulate_call(self, domain: str) -> Dict[str, str]:
        payload = dict(self.sample_payload)
        override = self.overrides.get(domain, {})
        payload.update(override)
        return payload

    def persist(self) -> None:
        if self._dirty:
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                self.cache_path.write_text(json.dumps(self.cache, indent=2), encoding="utf-8")
            except OSError as exc:  # pragma: no cover - read-only workspace guardrail
                logging.error("Failed to persist enrichment cache %s: %s", self.cache_path, exc)
                logging.info("Tip: re-run locally or relocate the workspace to a writable path.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Hillwinds ETL pipeline")
    parser.add_argument("--workspace", default=Path(__file__).parent, type=Path, help="Root directory containing the raw files")
    parser.add_argument("--full-refresh", action="store_true", help="Reprocess all rows and reset the high-water mark")
    parser.add_argument("--verbose", action="store_true", help="Enable debug logging")
    return parser.parse_args()


def configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")


def load_state(path: Path) -> Dict[str, Optional[str]]:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return {"employee_start_hwm": None, "last_run_utc": None}


def save_state(path: Path, state: Dict[str, Optional[str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.write_text(json.dumps(state, indent=2), encoding="utf-8")
    except OSError as exc:  # pragma: no cover - read-only workspace guardrail
        logging.error("Failed to persist state %s: %s", path, exc)
        logging.info("Tip: re-run locally or pass --workspace to a writable directory.")


def load_csv(path: Path) -> pd.DataFrame:
    logging.debug("Loading %s", path)
    return pd.read_csv(path)


def normalize_strings(df: pd.DataFrame, columns: Iterable[str]) -> None:
    for column in columns:
        if column in df.columns:
            df[column] = df[column].astype(str).str.strip().replace({"nan": "", "None": ""})


def extract_email_domain(email: str) -> Optional[str]:
    if not isinstance(email, str) or "@" not in email:
        return None
    return email.split("@")[-1].lower()


def infer_company_ein(row: pd.Series, lookup: Dict[str, str]) -> Optional[str]:
    if row.get("company_ein"):
        return row["company_ein"]
    domain = row.get("email_domain")
    if domain:
        return lookup.get(domain)
    return None


def record_errors(df: pd.DataFrame, mask: pd.Series, field: str, reason: str, accumulator: List[Dict[str, str]]) -> None:
    for _, row in df[mask].iterrows():
        accumulator.append(
            {
                "row_id": str(row.get("person_id", row.name)),
                "field": field,
                "error_reason": reason,
            }
        )


def clean_employee_chunk(df: pd.DataFrame, lookup: Dict[str, str], enricher: EnrichmentCache, ein_to_domain: Dict[str, str]) -> tuple[pd.DataFrame, List[Dict[str, str]]]:
    working = df.copy()
    normalize_strings(working, ["full_name", "title", "email", "company_ein", "notes"])
    working["start_date"] = pd.to_datetime(working["start_date"], errors="coerce")
    if "person_id" in working.columns:
        working["person_id"] = pd.to_numeric(working["person_id"], errors="coerce")
    working["company_ein"] = working["company_ein"].replace({"": None})
    working = working.sort_values(["person_id", "start_date"]).drop_duplicates(subset="person_id", keep="last")

    working["email_domain"] = working["email"].apply(extract_email_domain)
    working["company_ein"] = working.apply(lambda row: infer_company_ein(row, lookup), axis=1)

    errors: List[Dict[str, str]] = []
    invalid_email = ~working["email"].str.match(EMAIL_REGEX, na=False)
    invalid_email |= working["email_domain"].isin(BLOCKED_EMAIL_DOMAINS)
    record_errors(working, invalid_email, "email", "Invalid or blocked email", errors)

    missing_start = working["start_date"].isna()
    record_errors(working, missing_start, "start_date", "Missing or unparseable start_date", errors)

    missing_ein = working["company_ein"].isna()
    record_errors(working, missing_ein, "company_ein", "Unable to infer company_ein", errors)

    invalid_ids = working.index[invalid_email | missing_start | missing_ein]
    cleaned = working.drop(index=invalid_ids).copy()
    if cleaned.empty:
        return cleaned, errors

    cleaned = cleaned.sort_values(["company_ein", "start_date", "person_id"])
    cleaned["title"] = cleaned.groupby("company_ein")["title"].ffill().bfill()

    cleaned["notes_clean"] = cleaned["notes"].str.replace("notes:", "", case=False).str.strip()
    cleaned["notes_flag"] = cleaned["notes_clean"].str.contains("?", regex=False, na=False)

    # Enrichment per unique domain to keep retries minimal
    domains = cleaned["email_domain"].dropna().unique().tolist()
    enrichment_map = {domain: enricher.fetch(domain) for domain in domains}
    cleaned["enriched_industry"] = cleaned["email_domain"].map(lambda d: enrichment_map.get(d, {}).get("industry"))
    cleaned["enriched_revenue"] = cleaned["email_domain"].map(lambda d: enrichment_map.get(d, {}).get("revenue"))
    cleaned["enriched_headcount"] = cleaned["email_domain"].map(lambda d: enrichment_map.get(d, {}).get("headcount"))
    cleaned["enrichment_fetched_at"] = cleaned["email_domain"].map(lambda d: enrichment_map.get(d, {}).get("fetched_at"))

    cleaned["company_name"] = cleaned["company_ein"].map(lambda ein: derive_company_name(ein, ein_to_domain))
    cleaned["start_date_iso"] = cleaned["start_date"].dt.strftime("%Y-%m-%d")
    cleaned["record_processed_at"] = datetime.now(timezone.utc).isoformat()
    cleaned = cleaned.reindex(columns=BASE_COLUMNS)
    return cleaned, errors


def derive_company_name(ein: Optional[str], ein_to_domain: Dict[str, str]) -> Optional[str]:
    if not ein:
        return None
    domain = ein_to_domain.get(ein)
    if not domain:
        return f"EIN {ein}"
    base = domain.split(".")[0]
    return base.replace("-", " ").title()


def summarize_plans(plans: pd.DataFrame) -> pd.DataFrame:
    if plans.empty:
        return pd.DataFrame(columns=["company_ein", "plan_first_start", "plan_latest_end", "plan_types", "plan_carriers"])
    plans = plans.copy()
    plans["start_date"] = pd.to_datetime(plans["start_date"], errors="coerce")
    plans["end_date"] = pd.to_datetime(plans["end_date"], errors="coerce")
    summary = (
        plans.groupby("company_ein")
        .agg(
            plan_first_start=("start_date", "min"),
            plan_latest_end=("end_date", "max"),
            plan_types=("plan_type", lambda x: ", ".join(sorted(set(x.dropna())))),
            plan_carriers=("carrier_name", lambda x: ", ".join(sorted(set(x.dropna())))),
        )
        .reset_index()
    )
    summary["plan_first_start"] = summary["plan_first_start"].dt.strftime("%Y-%m-%d")
    summary["plan_latest_end"] = summary["plan_latest_end"].dt.strftime("%Y-%m-%d")
    return summary


def summarize_claims(claims: pd.DataFrame) -> pd.DataFrame:
    if claims.empty:
        return pd.DataFrame(
            columns=["company_ein", "claims_total_amount", "claims_total_count", "claims_last_service_date", "claims_avg_amount"]
        )
    claims = claims.copy()
    claims["service_date"] = pd.to_datetime(claims["service_date"], errors="coerce")
    summary = (
        claims.groupby("company_ein")
        .agg(
            claims_total_amount=("amount", "sum"),
            claims_total_count=("claim_id", "count"),
            claims_last_service_date=("service_date", "max"),
        )
        .reset_index()
    )
    summary["claims_avg_amount"] = summary["claims_total_amount"] / summary["claims_total_count"].replace({0: pd.NA})
    summary["claims_last_service_date"] = summary["claims_last_service_date"].dt.strftime("%Y-%m-%d")
    return summary


def upsert_records(existing: pd.DataFrame, new_records: pd.DataFrame, key: str = "person_id") -> pd.DataFrame:
    if existing is None or existing.empty:
        return new_records.copy()
    existing = existing.copy()
    mask = existing[key].isin(new_records[key])
    existing = existing.loc[~mask]
    combined = pd.concat([existing, new_records], ignore_index=True)
    return combined


def ensure_outputs_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def write_validation_errors(path: Path, errors: List[Dict[str, str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    df = pd.DataFrame(errors)
    if df.empty:
        df = pd.DataFrame(columns=["row_id", "field", "error_reason"])
    try:
        df.to_csv(path, index=False)
    except OSError as exc:  # pragma: no cover - ignorable on read-only sandboxes
        logging.error("Failed to write %s: %s", path, exc)
        logging.info("Tip: rerun locally or copy the console output if your workspace blocks file writes.")


def attach_context(df: pd.DataFrame, plans: pd.DataFrame, claims: pd.DataFrame) -> pd.DataFrame:
    enriched = df.merge(plans, on="company_ein", how="left").merge(claims, on="company_ein", how="left")
    columns_order = BASE_COLUMNS + PLAN_COLUMNS + CLAIM_COLUMNS
    for column in columns_order:
        if column not in enriched.columns:
            enriched[column] = pd.NA
    enriched = enriched[columns_order]
    return enriched.sort_values(["company_ein", "person_id"]).reset_index(drop=True)


def run_pipeline(cfg: PipelineConfig) -> None:
    ensure_outputs_dir(cfg.outputs_dir)

    employees = load_csv(cfg.workspace / "employees_raw.csv")
    plans = load_csv(cfg.workspace / "plans_raw.csv")
    claims = load_csv(cfg.workspace / "claims_raw.csv")

    state = {} if cfg.full_refresh else load_state(cfg.state_path)
    hwm_value = state.get("employee_start_hwm") if state else None
    logging.info("Current employee high-water mark: %s", hwm_value)

    employees["start_date"] = pd.to_datetime(employees["start_date"], errors="coerce")
    if cfg.full_refresh or not hwm_value:
        candidate = employees
    else:
        cutoff = pd.to_datetime(hwm_value)
        candidate = employees[employees["start_date"] > cutoff]
    logging.info("Rows eligible for processing: %s", len(candidate))

    ein_to_domain = {v: k for k, v in cfg.company_lookup.items()}
    enricher = EnrichmentCache(cfg.cache_path, cfg.api_sample_response, cfg.api_overrides)

    cleaned_chunk, validation_errors = clean_employee_chunk(candidate, cfg.company_lookup, enricher, ein_to_domain)
    logging.info("Valid rows in current batch: %s", len(cleaned_chunk))
    write_validation_errors(cfg.outputs_dir / VALIDATION_OUTPUT, validation_errors)

    existing_clean_base = None
    clean_path = cfg.outputs_dir / CLEAN_OUTPUT
    if not cfg.full_refresh and clean_path.exists():
        prior = pd.read_parquet(clean_path)
        existing_clean_base = prior[BASE_COLUMNS].copy()

    combined_base = (
        upsert_records(existing_clean_base, cleaned_chunk)
        if existing_clean_base is not None
        else cleaned_chunk.copy()
    )

    plan_summary = summarize_plans(plans)
    claim_summary = summarize_claims(claims)
    final_dataset = attach_context(combined_base, plan_summary, claim_summary)

    if not final_dataset.empty:
        clean_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            final_dataset.to_parquet(clean_path, index=False)
            logging.info("Wrote %s rows to %s", len(final_dataset), clean_path)
        except OSError as exc:  # pragma: no cover - read-only workspace guardrail
            logging.error("Failed to write %s: %s", clean_path, exc)
            logging.info("Tip: run locally or direct the output to a writable path with --workspace.")
    else:
        logging.warning("No clean data to write")

    max_start_date = employees["start_date"].max()
    new_state = {
        "employee_start_hwm": max_start_date.strftime("%Y-%m-%d") if pd.notna(max_start_date) else hwm_value,
        "last_run_utc": datetime.now(timezone.utc).isoformat(),
    }
    save_state(cfg.state_path, new_state)
    enricher.persist()

    logging.info(
        "Pipeline completed: rows_read=%s valid_batch=%s errors=%s",
        len(employees),
        len(cleaned_chunk),
        len(validation_errors),
    )


def main() -> None:
    args = parse_args()
    configure_logging(args.verbose)
    workspace = args.workspace.resolve()
    outputs_dir = workspace / "outputs"

    company_lookup = json.loads((workspace / "company_lookup.json").read_text(encoding="utf-8"))
    api_mock = json.loads((workspace / "api_mock.json").read_text(encoding="utf-8"))
    sample_response = api_mock.get("sample_response", {})
    api_overrides = {
        "acme.com": {"industry": "Manufacturing", "revenue": "350M", "headcount": "1200"},
        "bluehorizon.io": {"industry": "Healthcare", "revenue": "180M", "headcount": "750"},
        "pinecrestfoods.com": {"industry": "Food & Beverage", "revenue": "90M", "headcount": "410"},
    }

    cfg = PipelineConfig(
        workspace=workspace,
        outputs_dir=outputs_dir,
        company_lookup=company_lookup,
        api_sample_response=sample_response,
        api_overrides=api_overrides,
        state_path=outputs_dir / STATE_FILENAME,
        cache_path=outputs_dir / CACHE_FILENAME,
        full_refresh=args.full_refresh,
    )
    run_pipeline(cfg)


if __name__ == "__main__":
    main()
