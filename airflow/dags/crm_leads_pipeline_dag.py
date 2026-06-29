from __future__ import annotations

import logging
from datetime import datetime
from typing import Any

from airflow.decorators import dag, task

from pipelines.crm_leads import (
    DUPLICATE_EMAIL_THRESHOLD,
    INVALID_PHONE_THRESHOLD,
    NULL_EMAIL_THRESHOLD,
    build_publish_summary,
    build_source_data,
    find_duplicate_emails,
    normalize_leads,
    score_leads,
    validate_required_fields,
)


LOGGER = logging.getLogger(__name__)
DEFAULT_SCENARIO = "normal"
VALID_SCENARIOS = {"normal", "schema_drift", "null_spike", "duplicate_keys"}


@dag(
    dag_id="crm_leads_pipeline_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["crm", "dataops", "copilot"],
)
def crm_leads_pipeline_dag():
    @task
    def resolve_run_context() -> dict[str, str]:
        from airflow.operators.python import get_current_context

        context = get_current_context()
        dag_run = context["dag_run"]
        requested_scenario = dag_run.conf.get("scenario", DEFAULT_SCENARIO) if dag_run.conf else DEFAULT_SCENARIO
        scenario = requested_scenario if requested_scenario in VALID_SCENARIOS else DEFAULT_SCENARIO
        return {
            "dag_id": dag_run.dag_id,
            "dag_run_id": dag_run.run_id,
            "scenario": scenario,
        }

    @task
    def generate_source_data(run_context: dict[str, str]) -> list[dict[str, Any]]:
        rows = build_source_data(run_context["scenario"])
        LOGGER.info(
            "Generated %s synthetic leads for scenario '%s'. Sample=%s",
            len(rows),
            run_context["scenario"],
            rows[:2],
        )
        return rows

    @task
    def extract_leads(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        LOGGER.info("Extracted %s leads into pipeline memory.", len(rows))
        return rows

    @task
    def validate_schema(run_context: dict[str, str], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        validation = validate_required_fields(rows)
        if validation["missing_fields"]:
            raise ValueError(f"Missing required fields detected: {validation['missing_fields']}")

        LOGGER.info(
            "Validation summary for scenario '%s': null_email_count=%s null_email_rate=%.2f",
            run_context["scenario"],
            validation["null_email_count"],
            validation["null_email_rate"],
        )

        if validation["null_email_rate"] > NULL_EMAIL_THRESHOLD:
            raise ValueError(
                f"Email null rate {validation['null_email_rate']:.2f} exceeded threshold {NULL_EMAIL_THRESHOLD:.2f}."
            )
        return rows

    @task
    def normalize_fields(run_context: dict[str, str], rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        normalized_rows, invalid_phone_rows = normalize_leads(rows)
        if len(invalid_phone_rows) > INVALID_PHONE_THRESHOLD:
            raise ValueError(
                f"Phone normalization failed for rows: {invalid_phone_rows}. "
                "This simulates schema drift in upstream lead phone formatting."
            )

        LOGGER.info(
            "Normalized %s leads for scenario '%s'.",
            len(normalized_rows),
            run_context["scenario"],
        )
        return normalized_rows

    @task
    def deduplicate_leads(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        duplicate_emails = find_duplicate_emails(rows)
        if len(duplicate_emails) > DUPLICATE_EMAIL_THRESHOLD:
            raise ValueError(
                f"Duplicate email threshold exceeded. Duplicate groups: {duplicate_emails}"
            )
        LOGGER.info("No duplicate lead emails detected.")
        return rows

    @task
    def lead_scoring(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        scored_rows = score_leads(rows)
        LOGGER.info("Scored %s leads. Sample=%s", len(scored_rows), scored_rows[:2])
        return scored_rows

    @task
    def reconciliation_check(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        missing_scores = [row["lead_id"] for row in rows if "lead_score" not in row]
        if missing_scores:
            raise ValueError(f"Reconciliation failed because some leads are missing scores: {missing_scores}")

        LOGGER.info("Reconciliation passed for %s scored leads.", len(rows))
        return rows

    @task
    def publish_results(rows: list[dict[str, Any]]) -> dict[str, Any]:
        summary = build_publish_summary(rows)
        LOGGER.info("Publish summary: %s", summary)
        return summary

    run_context = resolve_run_context()
    raw_rows = generate_source_data(run_context)
    extracted_rows = extract_leads(raw_rows)
    validated_rows = validate_schema(run_context, extracted_rows)
    normalized_rows = normalize_fields(run_context, validated_rows)
    deduplicated_rows = deduplicate_leads(normalized_rows)
    scored_rows = lead_scoring(deduplicated_rows)
    reconciled_rows = reconciliation_check(scored_rows)
    publish_results(reconciled_rows)


crm_leads_pipeline_dag()
