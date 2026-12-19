import os
import tempfile

os.environ["SV_DB_PATH"] = os.path.join(tempfile.mkdtemp(), "api.sqlite")

from fastapi.testclient import TestClient  # noqa: E402

from app.main import app  # noqa: E402

c = TestClient(app)
ADMIN = {"X-API-Key": "demo-admin-key"}
CM = {"X-API-Key": "demo-cm-key"}


def test_health_and_ready():
    assert c.get("/healthz").status_code == 200
    assert c.get("/readyz").json()["status"] == "ready"


def test_auth_required_and_tenant_scoped():
    assert c.get("/v1/members").status_code == 401
    other = c.get("/v1/members", headers={"X-API-Key": "demo-other-tenant-key"}).json()
    assert other["count"] == 0


def test_worklist_excludes_suppressed_and_closed():
    wl = c.get("/v1/worklist", headers=CM).json()
    assert wl["care_manager"] == "Dube N." and wl["count"] > 0
    ids = {i["golden_id"] for i in wl["items"]}
    for gid in ids:
        m = c.get(f"/v1/members/{gid}", headers=CM).json()
        assert not m["suppressed"] and m["open_gaps"] and m["phone"]
    assert c.get("/v1/worklist?care_manager=Huang J.", headers=CM).status_code == 403


def test_outcome_drops_member_from_worklist():
    top = c.get("/v1/worklist", headers=CM).json()["items"][0]["golden_id"]
    r = c.post(f"/v1/members/{top}/outcomes", json={"outcome": "voicemail"},
               headers={**CM, "Idempotency-Key": "t-1"})
    assert r.status_code == 201 and r.json()["logged_by"] == "Dube N."
    ids = [i["golden_id"] for i in c.get("/v1/worklist", headers=CM).json()["items"]]
    assert top not in ids
    assert c.post(f"/v1/members/{top}/outcomes", json={"outcome": "bogus"}, headers=CM).status_code == 422


def test_search_by_name_in_body_and_admin():
    r = c.post("/v1/members/search", json={"name": "jefferies"}, headers=CM).json()
    assert r["count"] >= 1
    st = c.get("/v1/admin/status", headers=ADMIN).json()
    assert st["golden_members"] == 113  # 112 v1 + 1 v2-only member
    assert c.get("/v1/admin/status", headers=CM).status_code == 403
    assert "ingest status" in c.get("/admin?key=demo-admin-key").text
