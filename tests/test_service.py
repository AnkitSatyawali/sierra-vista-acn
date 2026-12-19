import copy
import itertools
import json
import os
import random

import pytest

from app import merge, priority
from app.store import Store

DATA = os.path.join(os.path.dirname(__file__), "..", "data")
T = "sierra-vista-acn"


def load(name):
    with open(os.path.join(DATA, name)) as f:
        return json.load(f)


FILES = [("members", f"members_page_{i}.json") for i in (1, 2, 3)] + [("claims", "recent_claims.json")]


def snapshot(store, tenant=T):
    rows = store.conn.execute(
        "SELECT golden_id, doc FROM golden_member WHERE tenant_id=? ORDER BY golden_id", (tenant,)).fetchall()
    return [(r[0], r[1]) for r in rows]


def fresh(tmp_path, name="db"):
    return Store(str(tmp_path / f"{name}.sqlite"))


def ingest_all(store, order, tenant=T):
    for kind, f in order:
        r = store.ingest(tenant, "lumenfield", kind, load(f), f)
        assert r["status"] == "succeeded"


# --------------------------------------------------------------- idempotency
def test_replay_same_file_is_noop(tmp_path):
    s = fresh(tmp_path)
    ingest_all(s, FILES)
    before = snapshot(s)
    r = s.ingest(T, "lumenfield", "members", load("members_page_1.json"), "members_page_1.json")
    assert r["rows_new"] == 0 and r["rows_duplicate"] == 50
    ingest_all(s, FILES)
    assert snapshot(s) == before


def test_any_order_gives_same_result(tmp_path):
    base = fresh(tmp_path, "base")
    ingest_all(base, FILES)
    expected = snapshot(base)
    assert len(expected) == 112
    perms = list(itertools.permutations(FILES))
    random.Random(7).shuffle(perms)
    for i, order in enumerate(perms[:6]):
        s = fresh(tmp_path, f"p{i}")
        ingest_all(s, list(order) + list(order[:2]))  # plus partial replays
        assert snapshot(s) == expected


def test_claims_before_members_still_close_gap(tmp_path):
    s = fresh(tmp_path)
    ingest_all(s, [FILES[3]] + FILES[:3])
    gid = merge.golden_id_for(T, "lumenfield", "SYN-M-055099")
    assert s.get_member(T, gid)["open_gaps"] == []


def test_failed_file_is_atomic(tmp_path):
    s = fresh(tmp_path)
    r = s.ingest(T, "lumenfield", "members", {"snapshot_date": "2026-12-10", "data": "not-a-list"}, "bad.json")
    assert r["status"] == "failed"
    assert snapshot(s) == []
    assert s.runs(T)[0]["status"] == "failed"


def test_bad_rows_go_to_dead_letter_not_whole_file(tmp_path):
    s = fresh(tmp_path)
    page = copy.deepcopy(load("members_page_3.json"))
    page["data"].append({"member_id": "garbage"})
    page["data"].append("not-an-object")
    r = s.ingest(T, "lumenfield", "members", page, "p3.json")
    assert r["status"] == "succeeded" and r["rows_rejected"] == 2 and r["rows_new"] == 12
    assert {x["reason"] for x in s.rejected(T)} == {"invalid_member_id", "row_not_object"}


# --------------------------------------------------------------- merge
def _ver(event_time, **over):
    rec, _ = merge.validate_member({
        "member_id": "SYN-M-000001", "first_name": "A", "last_name": "B", "sex": "F", "birth_year": 1950,
        "preferred_language": "en", "phone": "(503) 555-0101", "care_manager": "Dube N.", "risk_tier": 2,
        "open_gaps": ["CBP"], "last_contact_at": None, "last_contact_outcome": None,
        "contact_prefs": {"phone": True, "sms": False, "do_not_contact": False}, "deceased_date": None, **over})
    return {"event_time": event_time, "content_hash": merge.canonical_hash([event_time, rec]),
            "source": "lumenfield", "record": rec}


def test_newest_event_time_wins_regardless_of_arrival():
    old, new = _ver("2026-12-01", phone="(503) 555-0111"), _ver("2026-12-10", phone="(503) 555-0222")
    for order in ([old, new], [new, old]):
        g = merge.build_golden(order, [], 2026, "2026-12-16")
        assert g["phone"] == "(503) 555-0222"
        assert g["lineage"]["phone"] == {"source": "lumenfield", "event_time": "2026-12-10"}


def test_null_in_newer_version_does_not_erase_value():
    g = merge.build_golden([_ver("2026-12-01"), _ver("2026-12-10", phone="N/A")], [], 2026, "2026-12-16")
    assert g["phone"] == "(503) 555-0101"


def test_opt_out_and_deceased_are_sticky():
    a = _ver("2026-12-01", contact_prefs={"phone": True, "sms": False, "do_not_contact": True},
             deceased_date="2026-11-20")
    b = _ver("2026-12-10")  # newer feed forgot both flags
    g = merge.build_golden([a, b], [], 2026, "2026-12-16")
    assert g["suppressed"] and g["deceased_date"] == "2026-11-20"
    assert set(g["suppression_reasons"]) == {"deceased", "do_not_contact"}


def test_missing_prefs_fail_safe_to_opt_out():
    rec, issues = merge.validate_member({"member_id": "SYN-M-000002", "open_gaps": ["CBP"]})
    assert rec["contact_prefs"]["do_not_contact"] is True
    assert ("contact_prefs", "missing_or_invalid_treated_as_opt_out") in issues


@pytest.mark.parametrize("raw,ok", [("(503) 555-0102", True), ("503-555-0102", True), ("N/A", False),
                                    ("", False), ("000-000-0000", False), ("5550100", False),
                                    ("(503) 555-01", False)])
def test_phone_normalisation(raw, ok):
    assert (merge.normalize_phone(raw) is not None) == ok


def _claim(code, service, received, note="closes_gap"):
    rec = merge.validate_claim({"member_id": "SYN-M-000001", "code": code, "service_date": service,
                                "received_date": received, "note": note})
    return {"content_hash": merge.canonical_hash(rec), "source": "lumenfield", "record": rec}


def test_claim_closes_gap_only_when_closing_and_in_year():
    v = [_ver("2026-12-10", open_gaps=["CBP", "COL-E"])]
    g = merge.build_golden(v, [_claim("CBP", "2026-12-14", "2026-12-16"),
                               _claim("COL-E", "2025-06-01", "2026-12-15"),  # prior year
                               _claim("COL-E", "2026-12-12", "2026-12-13", note="informational")],
                           2026, "2026-12-16")
    assert g["open_gaps"] == ["COL-E"]
    assert g["gaps"]["CBP"]["status"] == "closed"


def test_later_snapshot_overrides_claim_eg_uncontrolled_bp():
    v = [_ver("2026-12-10", open_gaps=["CBP"]), _ver("2026-12-20", open_gaps=["CBP"])]
    g = merge.build_golden(v, [_claim("CBP", "2026-12-14", "2026-12-16")], 2026, "2026-12-31")
    assert g["open_gaps"] == ["CBP"]


# --------------------------------------------------------------- priority
NOW = priority.datetime.fromisoformat("2026-12-16T23:59:59+00:00")


def _m(gid, **kw):
    base = {"golden_id": gid, "first_name": "X", "last_name": gid, "phone": "(503) 555-0101", "risk_tier": 1,
            "open_gaps": ["CBP"], "last_contact_at": None, "last_contact_outcome": None,
            "contact_prefs": {"phone": True, "do_not_contact": False}, "deceased_date": None}
    base.update(kw)
    return base


def test_priority_order_and_explanations():
    ms = [_m("a"), _m("b", open_gaps=["CBP", "COL-E"]), _m("c", risk_tier=4),
          _m("d", last_contact_at="2026-12-14T10:00:00Z", last_contact_outcome="voicemail"),
          _m("e", deceased_date="2026-11-01"), _m("f", contact_prefs={"phone": True, "do_not_contact": True}),
          _m("g", phone=None), _m("h", open_gaps=[]),
          _m("w", last_contact_at="2026-10-01T10:00:00Z", last_contact_outcome="wrong_number")]
    rows = priority.rank(ms, NOW)
    assert [r["golden_id"] for r in rows] == ["b", "c", "a"]
    assert all(r["why"] for r in rows)
    with_def = priority.rank(ms, NOW, include_deferred=True)
    assert with_def[-1]["golden_id"] == "d" and with_def[-1]["deferred"]


def test_cooloff_windows():
    recent_reach = _m("r", last_contact_at="2026-11-30T10:00:00Z", last_contact_outcome="reached")  # 16d
    old_vm = _m("v", last_contact_at="2026-12-01T10:00:00Z", last_contact_outcome="voicemail")      # 15d
    assert priority.score_member(recent_reach, NOW)["deferred"]
    assert not priority.score_member(old_vm, NOW)["deferred"]


# --------------------------------------------------------------- tenancy + outcomes
def test_tenant_isolation_and_outcome_persistence(tmp_path):
    path = str(tmp_path / "t.sqlite")
    s = Store(path)
    ingest_all(s, FILES)
    gid = merge.golden_id_for(T, "lumenfield", "SYN-M-232663")
    assert s.get_member("other-aco", gid) is None
    r1 = s.add_outcome(T, gid, "reached", "2026-12-16T15:00:00Z", "Dube N.", None, "k1")
    r2 = s.add_outcome(T, gid, "reached", "2026-12-16T15:00:00Z", "Dube N.", None, "k1")
    assert r2["replayed"] and r1["outcome_id"] == r2["outcome_id"]
    s2 = Store(path)  # reopen = durable
    m = s2.get_member(T, gid)
    assert m["last_contact_outcome"] == "reached" and len(s2.list_outcomes(T, gid)) == 1
