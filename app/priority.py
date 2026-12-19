"""Explainable worklist ranking (proposed rule, pending Priya + care-ops sign-off).

score = 100 * open_gaps + 10 * risk_tier + min(days_since_contact, 90) / 3
Members are excluded (never ranked) when deceased / do-not-contact / no
usable phone / no open gap, and are *deferred* (pushed down, still listed
at the end when include_deferred=true) inside the cool-off window after an
attempt: 7 days for unreached attempts, 30 days after reaching them.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

COOLOFF_DAYS = {"reached": 30, "voicemail": 7, "no_answer": 7, "wrong_number": 7, "refused": 30}


def _days_between(later: datetime, ts: Optional[str]) -> Optional[int]:
    if not ts:
        return None
    t = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return max(0, (later - t).days)


def score_member(m: Dict[str, Any], now: datetime) -> Dict[str, Any]:
    """Returns {eligible, deferred, score, reasons[]}."""
    if m.get("deceased_date"):
        return {"eligible": False, "deferred": False, "score": 0, "reasons": ["excluded: deceased"]}
    if m["contact_prefs"].get("do_not_contact"):
        return {"eligible": False, "deferred": False, "score": 0, "reasons": ["excluded: do_not_contact"]}
    gaps = m.get("open_gaps") or []
    if not gaps:
        return {"eligible": False, "deferred": False, "score": 0, "reasons": ["excluded: no open gaps"]}
    if not m.get("phone") or not m["contact_prefs"].get("phone", True):
        return {"eligible": False, "deferred": False, "score": 0,
                "reasons": ["excluded: no usable phone - needs contact repair"]}

    # Repaired only if no newer wrong-number outcome was logged since the repair.
    repaired = m.get("phone_repaired_after") and m.get("phone_repaired_after") == m.get("last_contact_at")
    if m.get("last_contact_outcome") == "wrong_number" and not repaired:
        return {"eligible": False, "deferred": False, "score": 0,
                "reasons": ["excluded: last attempt was wrong number - needs contact repair"]}

    days = _days_between(now, m.get("last_contact_at"))
    reasons = [f"{len(gaps)} open gap(s): {', '.join(gaps)}"]
    risk = m.get("risk_tier") or 1
    reasons.append(f"risk tier {risk}")
    stale = 90 if days is None else min(days, 90)
    reasons.append("never contacted" if days is None else f"last contact {days}d ago ({m.get('last_contact_outcome')})")
    score = 100 * len(gaps) + 10 * risk + round(stale / 3, 1)

    deferred = False
    outcome = m.get("last_contact_outcome")
    if days is not None and outcome in COOLOFF_DAYS and days < COOLOFF_DAYS[outcome]:
        deferred = True
        reasons.append(f"deferred: {outcome} within {COOLOFF_DAYS[outcome]}d cool-off")
    return {"eligible": True, "deferred": deferred, "score": score, "reasons": reasons}


def rank(members: List[Dict[str, Any]], now: datetime, include_deferred: bool = False) -> List[Dict[str, Any]]:
    rows = []
    for m in members:
        s = score_member(m, now)
        if not s["eligible"] or (s["deferred"] and not include_deferred):
            continue
        rows.append((m, s))
    # Active before deferred, then score desc, then golden_id for determinism.
    rows.sort(key=lambda x: (x[1]["deferred"], -x[1]["score"], x[0]["golden_id"]))
    out = []
    for i, (m, s) in enumerate(rows, 1):
        out.append({
            "rank": i,
            "golden_id": m["golden_id"],
            "display_name": f"{m.get('first_name') or ''} {m.get('last_name') or ''}".strip(),
            "phone": m.get("phone"),
            "preferred_language": m.get("preferred_language"),
            "open_gaps": m["open_gaps"],
            "score": s["score"],
            "deferred": s["deferred"],
            "why": s["reasons"],
        })
    return out


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
