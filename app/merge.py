"""Pure merge / validation logic. No I/O here so it is easy to test.

Core property: the golden record is a pure function of the *set* of raw
records for a member. Ingest only ever adds to that set (dedup by content
hash), so replaying any file in any order converges on the same result.
"""
from __future__ import annotations

import hashlib
import json
import re
import uuid
from datetime import date, datetime
from typing import Any, Dict, List, Optional, Tuple

MEASURES = ("CBP", "COL-E")
MEMBER_ID_RE = re.compile(r"^SYN-M-\d{6}$")
GOLDEN_NS = uuid.UUID("6f1c2b8e-2d4a-4f5e-9c1a-5a0e7d3b9f10")
VALID_OUTCOMES = ("reached", "voicemail", "no_answer", "wrong_number", "refused")


class RejectRow(Exception):
    """Row is unusable (cannot be keyed). Goes to the dead-letter table."""


def canonical_hash(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def golden_id_for(tenant_id: str, source: str, source_member_id: str) -> str:
    """Opaque, stable, deterministic id - safe to put in URLs/bookmarks."""
    return "gm_" + uuid.uuid5(GOLDEN_NS, f"{tenant_id}|{source}|{source_member_id}").hex[:20]


def _parse_ts(value: Any) -> Optional[str]:
    if value in (None, ""):
        return None
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    except ValueError:
        raise ValueError("bad_timestamp")


def _parse_date(value: Any) -> Optional[str]:
    if value in (None, ""):
        return None
    return date.fromisoformat(str(value)).isoformat()


def normalize_phone(value: Any) -> Optional[str]:
    digits = re.sub(r"\D", "", str(value or ""))
    if len(digits) == 11 and digits.startswith("1"):
        digits = digits[1:]
    if len(digits) != 10 or len(set(digits)) == 1:
        return None
    return f"({digits[:3]}) {digits[3:6]}-{digits[6:]}"


def validate_member(row: Any) -> Tuple[Dict[str, Any], List[Tuple[str, str]]]:
    """Return (clean_record, issues). Raise RejectRow if the row can't be keyed."""
    if not isinstance(row, dict):
        raise RejectRow("row_not_object")
    mid = row.get("member_id")
    if not isinstance(mid, str) or not MEMBER_ID_RE.match(mid):
        raise RejectRow("invalid_member_id")
    issues: List[Tuple[str, str]] = []
    rec: Dict[str, Any] = {"member_id": mid}

    for f in ("first_name", "last_name", "sex", "preferred_language", "care_manager"):
        v = row.get(f)
        rec[f] = v.strip() if isinstance(v, str) and v.strip() else None
        if rec[f] is None:
            issues.append((f, "missing"))

    by = row.get("birth_year")
    rec["birth_year"] = by if isinstance(by, int) and 1900 <= by <= 2026 else None
    if rec["birth_year"] is None:
        issues.append(("birth_year", "invalid"))

    rt = row.get("risk_tier")
    rec["risk_tier"] = rt if isinstance(rt, int) and 1 <= rt <= 4 else None
    if rec["risk_tier"] is None:
        issues.append(("risk_tier", "invalid"))

    phone = normalize_phone(row.get("phone"))
    rec["phone"] = phone
    if phone is None:
        issues.append(("phone", "invalid"))

    gaps = row.get("open_gaps")
    if not isinstance(gaps, list):
        gaps = []
        issues.append(("open_gaps", "invalid"))
    unknown = [g for g in gaps if g not in MEASURES]
    if unknown:
        issues.append(("open_gaps", "unknown_measure"))
    rec["open_gaps"] = sorted({g for g in gaps if g in MEASURES})

    try:
        rec["last_contact_at"] = _parse_ts(row.get("last_contact_at"))
    except ValueError:
        rec["last_contact_at"] = None
        issues.append(("last_contact_at", "invalid"))
    oc = row.get("last_contact_outcome")
    rec["last_contact_outcome"] = oc if oc in VALID_OUTCOMES else None

    prefs = row.get("contact_prefs")
    if isinstance(prefs, dict) and isinstance(prefs.get("do_not_contact"), bool):
        rec["contact_prefs"] = {
            "phone": bool(prefs.get("phone")),
            "sms": bool(prefs.get("sms")),
            "do_not_contact": prefs["do_not_contact"],
        }
    else:
        # Unknown opt-out status: fail safe -> treat as do-not-contact.
        rec["contact_prefs"] = {"phone": False, "sms": False, "do_not_contact": True}
        issues.append(("contact_prefs", "missing_or_invalid_treated_as_opt_out"))

    try:
        rec["deceased_date"] = _parse_date(row.get("deceased_date"))
    except ValueError:
        # Something is there but unparseable: fail safe -> treat as deceased.
        rec["deceased_date"] = "unknown"
        issues.append(("deceased_date", "unparseable_treated_as_deceased"))
    return rec, issues


def validate_claim(row: Any) -> Dict[str, Any]:
    if not isinstance(row, dict):
        raise RejectRow("row_not_object")
    mid = row.get("member_id")
    if not isinstance(mid, str) or not MEMBER_ID_RE.match(mid):
        raise RejectRow("invalid_member_id")
    code = row.get("code")
    if not isinstance(code, str) or not code:
        raise RejectRow("missing_code")
    try:
        service = _parse_date(row.get("service_date"))
        received = _parse_date(row.get("received_date"))
    except ValueError:
        raise RejectRow("bad_date")
    if not service:
        raise RejectRow("missing_service_date")
    return {
        "member_id": mid,
        "code": code,
        "service_date": service,
        "received_date": received or service,
        "note": row.get("note"),
    }


# --------------------------------------------------------------------------
# Merge
# --------------------------------------------------------------------------
SIMPLE_FIELDS = (
    "first_name", "last_name", "sex", "birth_year", "preferred_language",
    "phone", "care_manager", "risk_tier",
)


def build_golden(
    member_versions: List[Dict[str, Any]],
    claims: List[Dict[str, Any]],
    measurement_year: int,
    as_of: str,
) -> Optional[Dict[str, Any]]:
    """member_versions: [{"event_time", "content_hash", "source", "record"}]
    claims: [{"content_hash", "source", "record"}]
    Returns golden dict or None when no member version exists yet
    (claims-only members wait for their demographics - order independent).
    """
    if not member_versions:
        return None
    # Newest event time first; content hash is a deterministic tie-break so
    # ingest order never changes the outcome.
    versions = sorted(member_versions, key=lambda v: (v["event_time"], v["content_hash"]), reverse=True)
    newest = versions[0]
    golden: Dict[str, Any] = {"source_member_id": newest["record"]["member_id"]}
    lineage: Dict[str, Any] = {}
    issues: List[Dict[str, str]] = []

    if len(versions) > 1 and versions[1]["event_time"] == newest["event_time"]:
        issues.append({"field": "*", "issue": "conflicting_versions_same_event_time"})

    for f in SIMPLE_FIELDS:
        chosen = None
        for v in versions:  # newest non-null value wins, field by field
            if v["record"].get(f) is not None:
                chosen = v
                break
        golden[f] = chosen["record"][f] if chosen else None
        if chosen:
            lineage[f] = {"source": chosen["source"], "event_time": chosen["event_time"]}

    # Last contact: latest by contact time across all versions (event time, not arrival).
    contacts = [v for v in versions if v["record"].get("last_contact_at")]
    if contacts:
        c = max(contacts, key=lambda v: (v["record"]["last_contact_at"], v["content_hash"]))
        golden["last_contact_at"] = c["record"]["last_contact_at"]
        golden["last_contact_outcome"] = c["record"].get("last_contact_outcome")
        lineage["last_contact_at"] = {"source": c["source"], "event_time": c["record"]["last_contact_at"]}
    else:
        golden["last_contact_at"] = None
        golden["last_contact_outcome"] = None

    # Safety flags are sticky: any version saying opted-out / deceased wins.
    dnc = [v for v in versions if v["record"]["contact_prefs"]["do_not_contact"]]
    golden["contact_prefs"] = dict(newest["record"]["contact_prefs"])
    golden["contact_prefs"]["do_not_contact"] = bool(dnc)
    src = dnc[0] if dnc else newest
    lineage["contact_prefs.do_not_contact"] = {"source": src["source"], "event_time": src["event_time"]}
    dec = [v for v in versions if v["record"].get("deceased_date")]
    golden["deceased_date"] = dec[0]["record"]["deceased_date"] if dec else None
    if dec:
        lineage["deceased_date"] = {"source": dec[0]["source"], "event_time": dec[0]["event_time"]}

    # Gaps: start from the newest snapshot, then let later claims close them.
    gap_state: Dict[str, Dict[str, Any]] = {}
    for g in newest["record"]["open_gaps"]:
        gap_state[g] = {"status": "open", "evidence": f"open in source snapshot {newest['event_time']}"}
    year_start = f"{measurement_year}-01-01"
    for c in sorted(claims, key=lambda c: (c["record"]["service_date"], c["content_hash"])):
        r = c["record"]
        g = r["code"]
        if g not in gap_state or gap_state[g]["status"] != "open" or r.get("note") != "closes_gap":
            continue
        if not (year_start <= r["service_date"] <= as_of):
            continue
        # If the vendor produced a snapshot *after* receiving this claim and
        # still lists the gap open (e.g. uncontrolled BP), trust the snapshot.
        if any(v["event_time"] >= r["received_date"] and g in v["record"]["open_gaps"] for v in versions):
            continue
        gap_state[g] = {"status": "closed", "evidence": f"claim {g} service_date {r['service_date']}"}
        lineage[f"gap.{g}"] = {"source": c["source"], "event_time": r["service_date"]}

    golden["gaps"] = gap_state
    golden["open_gaps"] = sorted(g for g, s in gap_state.items() if s["status"] == "open")

    reasons = []
    if golden["deceased_date"]:
        reasons.append("deceased")
    if golden["contact_prefs"]["do_not_contact"]:
        reasons.append("do_not_contact")
    golden["suppressed"] = bool(reasons)
    golden["suppression_reasons"] = reasons
    golden["lineage"] = lineage
    golden["data_as_of"] = newest["event_time"]
    golden["issues"] = issues
    return golden
