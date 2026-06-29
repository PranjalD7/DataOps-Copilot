from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any


LeadRecord = dict[str, Any]

REQUIRED_FIELDS = [
    "lead_id",
    "full_name",
    "email",
    "phone",
    "company",
    "job_title",
    "country",
    "state",
    "lead_source",
    "created_at",
]

NULL_EMAIL_THRESHOLD = 0.4
INVALID_PHONE_THRESHOLD = 0
DUPLICATE_EMAIL_THRESHOLD = 0


def build_source_data(scenario: str) -> list[LeadRecord]:
    base_time = datetime(2026, 6, 1, 9, 0, 0)
    rows: list[LeadRecord] = [
        {
            "lead_id": "L001",
            "full_name": "Ava Patel",
            "email": "AVA.PATEL@example.com",
            "phone": "+1 (415) 555-0101",
            "company": "Northwind Health",
            "job_title": "RevOps Manager",
            "country": "USA",
            "state": "CA",
            "lead_source": "website",
            "created_at": (base_time + timedelta(minutes=0)).isoformat(),
        },
        {
            "lead_id": "L002",
            "full_name": "Liam Chen",
            "email": "liam.chen@example.com",
            "phone": "+1 415-555-0102",
            "company": "Acme Industrial",
            "job_title": "Data Director",
            "country": "USA",
            "state": "NY",
            "lead_source": "linkedin_campaign",
            "created_at": (base_time + timedelta(minutes=3)).isoformat(),
        },
        {
            "lead_id": "L003",
            "full_name": "Mia Thompson",
            "email": "mia.thompson@example.com",
            "phone": "+1 415-555-0103",
            "company": "BrightBridge",
            "job_title": "Operations Analyst",
            "country": "USA",
            "state": "WA",
            "lead_source": "salesforce_import",
            "created_at": (base_time + timedelta(minutes=6)).isoformat(),
        },
        {
            "lead_id": "L004",
            "full_name": "Noah Garcia",
            "email": "noah.garcia@example.com",
            "phone": "+1 415-555-0104",
            "company": "Pioneer Labs",
            "job_title": "Marketing Ops Lead",
            "country": "USA",
            "state": "TX",
            "lead_source": "partner_referral",
            "created_at": (base_time + timedelta(minutes=9)).isoformat(),
        },
        {
            "lead_id": "L005",
            "full_name": "Sophia Johnson",
            "email": "sophia.johnson@example.com",
            "phone": "+1 415-555-0105",
            "company": "Skyline Retail",
            "job_title": "CRM Specialist",
            "country": "USA",
            "state": "IL",
            "lead_source": "website",
            "created_at": (base_time + timedelta(minutes=12)).isoformat(),
        },
        {
            "lead_id": "L006",
            "full_name": "Ethan Brown",
            "email": "ethan.brown@example.com",
            "phone": "+1 415-555-0106",
            "company": "Aster Finance",
            "job_title": "Growth Manager",
            "country": "USA",
            "state": "MA",
            "lead_source": "webinar",
            "created_at": (base_time + timedelta(minutes=15)).isoformat(),
        },
        {
            "lead_id": "L007",
            "full_name": "Isabella Lee",
            "email": "isabella.lee@example.com",
            "phone": "+1 415-555-0107",
            "company": "Summit Energy",
            "job_title": "Business Analyst",
            "country": "USA",
            "state": "CO",
            "lead_source": "salesforce_import",
            "created_at": (base_time + timedelta(minutes=18)).isoformat(),
        },
        {
            "lead_id": "L008",
            "full_name": "James Wilson",
            "email": "james.wilson@example.com",
            "phone": "+1 415-555-0108",
            "company": "Nova Logistics",
            "job_title": "Sales Ops",
            "country": "USA",
            "state": "GA",
            "lead_source": "linkedin_campaign",
            "created_at": (base_time + timedelta(minutes=21)).isoformat(),
        },
    ]

    if scenario == "schema_drift":
        base_rows = [row.copy() for row in rows]
        base_rows[1]["phone"] = "call-me-maybe"
        base_rows[4]["phone"] = "ext. 45"
        return base_rows

    if scenario == "null_spike":
        base_rows = [row.copy() for row in rows]
        for index in [0, 2, 5, 7]:
            base_rows[index]["email"] = None
        return base_rows

    if scenario == "duplicate_keys":
        base_rows = [row.copy() for row in rows]
        base_rows[2]["email"] = "liam.chen@example.com"
        base_rows[5]["email"] = "liam.chen@example.com"
        return base_rows

    return [row.copy() for row in rows]


def validate_required_fields(rows: list[LeadRecord]) -> dict[str, Any]:
    missing_fields: dict[str, list[str]] = {}
    for row in rows:
        missing = [field for field in REQUIRED_FIELDS if field not in row]
        if missing:
            missing_fields[row.get("lead_id", "unknown")] = missing

    null_email_count = sum(1 for row in rows if not row.get("email"))
    null_email_rate = null_email_count / len(rows) if rows else 0

    return {
        "missing_fields": missing_fields,
        "null_email_count": null_email_count,
        "null_email_rate": null_email_rate,
    }


def normalize_leads(rows: list[LeadRecord]) -> tuple[list[LeadRecord], list[dict[str, str]]]:
    normalized_rows: list[LeadRecord] = []
    invalid_phone_rows: list[dict[str, str]] = []

    for row in rows:
        email = row.get("email")
        normalized_email = email.strip().lower() if isinstance(email, str) else email

        phone = str(row.get("phone", "")).strip()
        phone_digits = "".join(character for character in phone if character.isdigit())
        if len(phone_digits) < 10:
            invalid_phone_rows.append(
                {
                    "lead_id": row["lead_id"],
                    "phone": phone,
                }
            )

        normalized_rows.append(
            {
                **row,
                "email": normalized_email,
                "phone": phone_digits,
                "lead_source": str(row["lead_source"]).strip().lower(),
                "full_name": str(row["full_name"]).strip(),
                "company": str(row["company"]).strip(),
            }
        )

    return normalized_rows, invalid_phone_rows


def find_duplicate_emails(rows: list[LeadRecord]) -> dict[str, list[str]]:
    email_to_ids: dict[str, list[str]] = {}
    for row in rows:
        email = row.get("email")
        if not email:
            continue
        email_to_ids.setdefault(str(email), []).append(row["lead_id"])
    return {
        email: lead_ids
        for email, lead_ids in email_to_ids.items()
        if len(lead_ids) > 1
    }


def score_leads(rows: list[LeadRecord]) -> list[LeadRecord]:
    scored_rows: list[LeadRecord] = []
    for row in rows:
        score = 40
        if row.get("email"):
            score += 20
        if len(str(row.get("phone", ""))) >= 10:
            score += 15
        if row.get("company"):
            score += 15
        if row.get("lead_source") in {"website", "partner_referral", "webinar"}:
            score += 10
        scored_rows.append({**row, "lead_score": min(score, 100)})
    return scored_rows


def build_publish_summary(rows: list[LeadRecord]) -> dict[str, Any]:
    sources = sorted({str(row["lead_source"]) for row in rows})
    average_score = round(
        sum(int(row["lead_score"]) for row in rows) / len(rows),
        1,
    ) if rows else 0.0
    return {
        "published_record_count": len(rows),
        "lead_sources": sources,
        "average_lead_score": average_score,
    }
