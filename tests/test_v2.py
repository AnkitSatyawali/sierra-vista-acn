"""Lumenfield member schema v2 cutover."""
import copy
import itertools

from app import merge
from app.store import Store
from tests.test_service import FILES, T, fresh, load, snapshot

V2 = ("members", "members_v2_sample.json")


def golden(s, mid):
    gid = merge.golden_id_for(T, "lumenfield", mid)
    return s.get_member(T, gid)


def ingest(s, order):
    for kind, f in order:
        r = s.ingest(T, "lumenfield", kind, load(f), f)
        assert r["status"] == "succeeded", r


def test_v2_mapping():
    rec, et = merge.v2_to_v1(load("members_v2_sample.json")["records"][0])
    assert et == "2026-12-15T14:02:00Z"
    assert rec["member_id"] == "SYN-M-038963" and rec["first_name"] == "Tomas"
    assert rec["risk_tier"] == 3 and rec["preferred_language"] == "es"
    assert rec["open_gaps"] == ["CBP", "COL-E"]
    assert rec["contact_prefs"]["do_not_contact"] is True


def test_v2_updates_existing_golden_records(tmp_path):
    s = fresh(tmp_path)
    ingest(s, FILES + [V2])
    g = golden(s, "SYN-M-038963")          # v1 consent ok -> v2 revoked
    assert g["suppressed"] and "do_not_contact" in g["suppression_reasons"]
    assert g["lineage"]["risk_tier"]["event_time"] == "2026-12-15T14:02:00Z"
    g = golden(s, "SYN-M-919245")          # wrong number in v1, new phone in v2
    assert g["phone"] == "(414) 555-0188"
    assert g["phone_repaired_after"] == g["last_contact_at"]
    from datetime import datetime
    from app import priority
    assert priority.score_member(g, datetime.fromisoformat("2026-12-16T23:59:59+00:00"))["eligible"]
    g = golden(s, "SYN-M-655463")          # deceased in both; stays suppressed
    assert g["suppressed"]
    g = golden(s, "SYN-M-263045")          # v2 phone blank -> keep v1's (also blank)
    assert g is not None
    assert golden(s, "SYN-M-900417") is not None  # v2-only member created


def test_v1_and_v2_any_order_converge(tmp_path):
    results = set()
    order = FILES + [V2]
    for i, perm in enumerate([order, list(reversed(order)), [V2] + FILES]):
        s = fresh(tmp_path, f"p{i}")
        ingest(s, perm)
        ingest(s, perm)  # replay the whole drop
        results.add(tuple(snapshot(s)))
    assert len(results) == 1


def test_v2_replay_and_in_file_duplicate_are_noops(tmp_path):
    s = fresh(tmp_path)
    ingest(s, FILES + [V2])
    before = snapshot(s)
    r = s.ingest(T, "lumenfield", "members", load("members_v2_sample.json"), "again")
    assert r["rows_new"] == 0 and r["rows_duplicate"] == 7
    assert snapshot(s) == before


def test_v2_bad_rows_rejected_with_metric(tmp_path):
    s = fresh(tmp_path)
    p = load("members_v2_sample.json")
    bad = copy.deepcopy(p["records"][1])
    bad.pop("record_updated_at")
    p["records"] = [bad, {"no_subject": True}, p["records"][1]]
    r = s.ingest(T, "lumenfield", "members", p, "bad.json")
    assert r["status"] == "succeeded" and r["rows_rejected"] == 2
    assert r["v2_mapping_failures"] == 2 and r["rows_new"] == 1


def test_v2_missing_consent_fails_safe(tmp_path):
    row = copy.deepcopy(load("members_v2_sample.json")["records"][1])
    row["consent"] = {"outreach": "pending"}
    rec, issues = merge.validate_member(merge.v2_to_v1(row)[0])
    assert rec["contact_prefs"]["do_not_contact"] is True


def test_schema_switch_rejects_disabled_version(tmp_path):
    s = Store(str(tmp_path / "x.sqlite"), accepted_schemas=("v1",))
    r = s.ingest(T, "lumenfield", "members", load("members_v2_sample.json"), "v2")
    assert r["status"] == "failed" and snapshot(s) == []
