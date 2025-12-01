"""Simpler yet functional ETL for the Hillwinds take-home exercise."""

from __future__ import annotations

import argparse
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List, Optional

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
CLAIM_COLUMNS = ["claims_total_amount", "claims_total_count", "claims_avg_amount", "claims_last_service_date"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the Hillwinds ETL pipeline")
    parser.add_argument("--workspace", default=Path(__file__).parent, type=Path)
    parser.add_argument("--full-refresh", action="store_true")
    parser.add_argument("--verbose", action="store_true")
    return parser.parse_args()


def configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.INFO
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(message)s")


def read_json(path: Path, default: Dict) -> Dict:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return dict(default)


def safe_write_json(path: Path, payload: Dict, label: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        path.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    except OSError as exc:
        logging.error("Failed to persist %s (%s): %s", label, path, exc)


def safe_write_csv(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        df.to_csv(path, index=False)
        logging.info("Wrote %s", path)
    except OSError as exc:
        logging.error("Failed to write %s: %s", path, exc)


def safe_write_parquet(df: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        df.to_parquet(path, index=False)
        logging.info("Wrote %s", path)
    except OSError as exc:
        logging.error("Failed to write %s: %s", path, exc)


def extract_domain(email: str) -> Optional[str]:
    if isinstance(email, str) and "@" in email:
        return email.split("@")[-1].lower()
    return None


def derive_company_name(ein: Optional[str], lookup: Dict[str, str]) -> Optional[str]:
    if not ein:
        return None
    domain = lookup.get(ein)
    if not domain:
        return f"EIN {ein}"
    return domain.split(".")[0].replace("-", " ").title()


def summarize_plans(plans: pd.DataFrame) -> pd.DataFrame:
    if plans.empty:
        return pd.DataFrame(columns=["company_ein", *PLAN_COLUMNS])
    tmp = plans.copy()
    tmp["start_date"] = pd.to_datetime(tmp["start_date"], errors="coerce")
    tmp["end_date"] = pd.to_datetime(tmp["end_date"], errors="coerce")
    summary = (
        tmp.groupby("company_ein")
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
        return pd.DataFrame(columns=["company_ein", *CLAIM_COLUMNS])
    tmp = claims.copy()
    tmp["service_date"] = pd.to_datetime(tmp["service_date"], errors="coerce")
    summary = (
        tmp.groupby("company_ein")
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


def validate_and_enrich(
    employees: pd.DataFrame,
    lookup: Dict[str, str],
    cache: Dict[str, Dict[str, str]],
    sample_response: Dict[str, str],
    overrides: Dict[str, Dict[str, str]],
) -> tuple[pd.DataFrame, List[Dict[str, str]]]:
    df = employees.copy()
    df["start_date"] = pd.to_datetime(df["start_date"], errors="coerce")
    df["person_id"] = pd.to_numeric(df["person_id"], errors="coerce")
    df["email_domain"] = df["email"].apply(extract_domain)
    df["company_ein"] = df.apply(
        lambda row: row.get("company_ein") or lookup.get(row.get("email_domain")), axis=1
    )

    errors: List[Dict[str, str]] = []
    invalid_email = ~df["email"].str.match(EMAIL_REGEX, na=False)
    invalid_email |= df["email_domain"].isin(BLOCKED_EMAIL_DOMAINS)
    missing_start = df["start_date"].isna()
    missing_ein = df["company_ein"].isna()

    def add_errors(mask, field, reason):
        for _, row in df[mask].iterrows():
            errors.append({"row_id": str(row.get("person_id")), "field": field, "error_reason": reason})

    add_errors(invalid_email, "email", "Invalid or blocked email")
    add_errors(missing_start, "start_date", "Missing or unparseable start_date")
    add_errors(missing_ein, "company_ein", "Unable to infer company_ein")

    cleaned = df.loc[~(invalid_email | missing_start | missing_ein)].copy()
    if cleaned.empty:
        return cleaned, errors

    cleaned = cleaned.sort_values(["company_ein", "start_date", "person_id"])
    cleaned["title"] = cleaned.groupby("company_ein")["title"].ffill().bfill()
    cleaned["notes_clean"] = cleaned["notes"].fillna("").str.replace("notes:", "", case=False).str.strip()
    cleaned["notes_flag"] = cleaned["notes_clean"].str.contains("?", regex=False, na=False)

    def get_enrichment(domain: Optional[str]) -> Dict[str, str]:
        if not domain:
            return {}
        domain = domain.lower()
        payload = cache.get(domain)
        if payload:
            return payload
        payload = dict(sample_response)
        payload.update(overrides.get(domain, {}))
        payload["fetched_at"] = datetime.now(timezone.utc).isoformat()
        cache[domain] = payload
        return payload

    enrichment_series = cleaned["email_domain"].map(get_enrichment)
    cleaned["enriched_industry"] = enrichment_series.map(lambda x: x.get("industry"))
    cleaned["enriched_revenue"] = enrichment_series.map(lambda x: x.get("revenue"))
    cleaned["enriched_headcount"] = enrichment_series.map(lambda x: x.get("headcount"))
    cleaned["enrichment_fetched_at"] = enrichment_series.map(lambda x: x.get("fetched_at"))

    ein_lookup = {v: k for k, v in lookup.items()}
    cleaned["company_name"] = cleaned["company_ein"].map(lambda ein: derive_company_name(ein, ein_lookup))
    cleaned["start_date_iso"] = cleaned["start_date"].dt.strftime("%Y-%m-%d")
    cleaned["record_processed_at"] = datetime.now(timezone.utc).isoformat()
    cleaned = cleaned[BASE_COLUMNS]
    return cleaned, errors


def upsert(existing: Optional[pd.DataFrame], new_rows: pd.DataFrame) -> pd.DataFrame:
    if existing is None or existing.empty:
        return new_rows.copy()
    existing = existing.copy()
    existing = existing.loc[~existing["person_id"].isin(new_rows["person_id"])]
    return pd.concat([existing, new_rows], ignore_index=True)


def attach_context(cleaned: pd.DataFrame, plans: pd.DataFrame, claims: pd.DataFrame) -> pd.DataFrame:
    enriched = cleaned.merge(plans, on="company_ein", how="left").merge(claims, on="company_ein", how="left")
    for column in BASE_COLUMNS + PLAN_COLUMNS + CLAIM_COLUMNS:
        if column not in enriched.columns:
            enriched[column] = pd.NA
    return enriched[BASE_COLUMNS + PLAN_COLUMNS + CLAIM_COLUMNS]


def run_pipeline(workspace: Path, full_refresh: bool, verbose: bool) -> None:
    configure_logging(verbose)
    outputs = workspace / "outputs"
    outputs.mkdir(parents=True, exist_ok=True)

    employees = pd.read_csv(workspace / "employees_raw.csv")
    plans = pd.read_csv(workspace / "plans_raw.csv")
    claims = pd.read_csv(workspace / "claims_raw.csv")
    lookup = read_json(workspace / "company_lookup.json", {})
    api_mock = read_json(workspace / "api_mock.json", {})
    sample_response = api_mock.get("sample_response", {})

    state_path = outputs / STATE_FILENAME
    cache_path = outputs / CACHE_FILENAME
    state = {} if full_refresh else read_json(state_path, {"employee_start_hwm": None, "last_run_utc": None})
    cache = read_json(cache_path, {})

    employees["start_date"] = pd.to_datetime(employees["start_date"], errors="coerce")
    hwm = None if full_refresh else state.get("employee_start_hwm")
    if hwm:
        candidate = employees[employees["start_date"] > pd.to_datetime(hwm)]
    else:
        candidate = employees
    logging.info("Rows eligible for processing: %s", len(candidate))

    overrides = {
        "acme.com": {"industry": "Manufacturing", "revenue": "350M", "headcount": "1200"},
        "bluehorizon.io": {"industry": "Healthcare", "revenue": "180M", "headcount": "750"},
        "pinecrestfoods.com": {"industry": "Food & Beverage", "revenue": "90M", "headcount": "410"},
    }

    cleaned, errors = validate_and_enrich(candidate, lookup, cache, sample_response, overrides)
    logging.info("Valid rows in batch: %s", len(cleaned))
    validation_df = pd.DataFrame(errors)
    if validation_df.empty:
        validation_df = pd.DataFrame(columns=["row_id", "field", "error_reason"])
    safe_write_csv(validation_df, outputs / VALIDATION_OUTPUT)

    clean_path = outputs / CLEAN_OUTPUT
    existing = None
    if not full_refresh and clean_path.exists():
        existing = pd.read_parquet(clean_path)[BASE_COLUMNS]

    combined = upsert(existing, cleaned)
    plan_summary = summarize_plans(plans)
    claim_summary = summarize_claims(claims)
    final_df = attach_context(combined, plan_summary, claim_summary)
    if not final_df.empty:
        safe_write_parquet(final_df, clean_path)

    max_start = employees["start_date"].max()
    new_state = {
        "employee_start_hwm": max_start.strftime("%Y-%m-%d") if pd.notna(max_start) else hwm,
        "last_run_utc": datetime.now(timezone.utc).isoformat(),
    }
    safe_write_json(state_path, new_state, "state")
    safe_write_json(cache_path, cache, "enrichment cache")

    logging.info("Pipeline completed: rows_read=%s valid_batch=%s errors=%s", len(employees), len(cleaned), len(errors))


def main() -> None:
    args = parse_args()
    run_pipeline(args.workspace.resolve(), args.full_refresh, args.verbose)


if __name__ == "__main__":
    main()
