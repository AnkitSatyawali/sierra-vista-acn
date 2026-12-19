"""Sierra Vista ACN golden-record service (FastAPI)."""
from __future__ import annotations

import glob
import html
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

from . import merge, priority
from .store import Store

# ----------------------------------------------------------------- config
DB_PATH = os.getenv("SV_DB_PATH", "/tmp/sierra_vista.db")
DATA_DIR = os.getenv("SV_DATA_DIR", os.path.join(os.path.dirname(__file__), "..", "data"))
AS_OF = os.getenv("SV_AS_OF", "2026-12-16")
SOURCE = "lumenfield"
DEFAULT_TENANT = "sierra-vista-acn"
# API key -> principal. Production: short-lived OIDC tokens (shift-length sessions).
API_KEYS: Dict[str, Dict[str, str]] = json.loads(os.getenv("SV_API_KEYS", json.dumps({
    "demo-admin-key": {"tenant": DEFAULT_TENANT, "user": "admin.demo", "role": "admin"},
    "demo-cm-key": {"tenant": DEFAULT_TENANT, "user": "Dube N.", "role": "care_manager"},
    "demo-other-tenant-key": {"tenant": "other-aco", "user": "other.admin", "role": "admin"},
})))


# ----------------------------------------------------------------- logging (no PHI)
class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        base = {"ts": datetime.now(timezone.utc).isoformat(), "level": record.levelname, "msg": record.getMessage()}
        base.update(getattr(record, "extra_fields", {}))
        return json.dumps(base)


log = logging.getLogger("sv")
_h = logging.StreamHandler()
_h.setFormatter(JsonFormatter())
log.handlers = [_h]
log.setLevel(logging.INFO)
log.propagate = False


def jlog(msg: str, **fields: Any) -> None:
    log.info(msg, extra={"extra_fields": fields})


# ----------------------------------------------------------------- app
app = FastAPI(title="Sierra Vista ACN golden-record service", version="1.0.0")
MEMBER_SCHEMAS = tuple(s.strip() for s in os.getenv("SV_MEMBER_SCHEMAS", "v1,v2").split(",") if s.strip())
store = Store(DB_PATH, measurement_year=int(AS_OF[:4]), as_of=AS_OF, accepted_schemas=MEMBER_SCHEMAS)
METRICS = {"requests_total": 0, "errors_total": 0, "latency_ms_sum": 0.0, "v2_mapping_failures_total": 0}


def log_ingest(r: Dict[str, Any]) -> None:
    """Counts + run id only - never row contents (no PHI)."""
    fails = r.get("v2_mapping_failures", 0)
    METRICS["v2_mapping_failures_total"] += fails
    jlog("ingest", run_id=r["run_id"], status=r["status"], schema=r.get("schema"),
         rows_new=r["rows_new"], rows_rejected=r["rows_rejected"], v2_mapping_failures=fails)


def now_clock() -> datetime:
    """Worklist clock pinned to the snapshot date so results are reproducible."""
    return datetime.fromisoformat(AS_OF + "T23:59:59+00:00")


def bootstrap() -> None:
    """Load the bundled exports at startup. Safe to repeat (idempotent)."""
    files = sorted(glob.glob(os.path.join(DATA_DIR, "members_page_*.json")))
    files += sorted(glob.glob(os.path.join(DATA_DIR, "members_v2_*.json")))
    claims = os.path.join(DATA_DIR, "recent_claims.json")
    for f in files:
        with open(f) as fh:
            payload = json.load(fh)
        if merge.detect_schema(payload) not in MEMBER_SCHEMAS:
            jlog("ingest_skipped", file=os.path.basename(f), reason="schema_disabled")
            continue
        log_ingest(store.ingest(DEFAULT_TENANT, SOURCE, "members", payload, os.path.basename(f)))
    if os.path.exists(claims):
        with open(claims) as fh:
            log_ingest(store.ingest(DEFAULT_TENANT, SOURCE, "claims", json.load(fh), "recent_claims.json"))


if os.getenv("SV_BOOTSTRAP", "1") == "1":
    bootstrap()


@app.middleware("http")
async def access_log(request: Request, call_next):
    rid = uuid.uuid4().hex[:12]
    t0 = time.perf_counter()
    try:
        resp = await call_next(request)
    except Exception:
        METRICS["errors_total"] += 1
        jlog("unhandled_error", request_id=rid, method=request.method)
        return JSONResponse({"error": "internal_error", "request_id": rid}, status_code=500)
    ms = (time.perf_counter() - t0) * 1000
    METRICS["requests_total"] += 1
    METRICS["latency_ms_sum"] += ms
    route = request.scope.get("route")
    # Log the route *template* only: never the concrete path or query string.
    jlog("request", request_id=rid, method=request.method, route=getattr(route, "path", "unmatched"),
         status=resp.status_code, ms=round(ms, 1))
    resp.headers["X-Request-ID"] = rid
    resp.headers["Cache-Control"] = "no-store"
    return resp


# ----------------------------------------------------------------- auth
def principal(authorization: Optional[str] = Header(None), x_api_key: Optional[str] = Header(None)) -> Dict[str, str]:
    key = x_api_key or (authorization[7:] if authorization and authorization.startswith("Bearer ") else None)
    p = API_KEYS.get(key or "")
    if not p:
        raise HTTPException(401, "missing or invalid API key")
    return p


def admin(p: Dict[str, str] = Depends(principal)) -> Dict[str, str]:
    if p["role"] != "admin":
        raise HTTPException(403, "admin role required")
    return p


def freshness(tenant: str) -> Dict[str, Any]:
    s = store.status(tenant)
    return {"source_data_as_of": s["source_data_as_of"], "last_successful_ingest_at": s["last_successful_ingest_at"]}


def public_member(g: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in g.items() if k != "source_member_id"} | {"source_member_id": g["source_member_id"]}


# ----------------------------------------------------------------- health
@app.get("/healthz")
def healthz():
    return {"status": "ok"}


@app.get("/readyz")
def readyz():
    try:
        ok = store.ping()
        s = store.status(DEFAULT_TENANT)
    except Exception:
        return JSONResponse({"status": "not_ready"}, status_code=503)
    ready = ok and s["golden_members"] > 0
    return JSONResponse({"status": "ready" if ready else "not_ready", **freshness(DEFAULT_TENANT)},
                        status_code=200 if ready else 503)


@app.get("/metrics")
def metrics():
    s = store.status(DEFAULT_TENANT)
    n = max(METRICS["requests_total"], 1)
    lines = [
        f"sv_requests_total {METRICS['requests_total']}",
        f"sv_errors_total {METRICS['errors_total']}",
        f"sv_v2_mapping_failures_total {METRICS['v2_mapping_failures_total']}",
        f"sv_request_latency_ms_avg {METRICS['latency_ms_sum'] / n:.2f}",
        f"sv_golden_members {s['golden_members']}",
        f"sv_rejected_rows {s['rejected_rows']}",
        f"sv_outcomes {s['outcomes']}",
    ]
    return HTMLResponse("\n".join(lines) + "\n", media_type="text/plain")


# ----------------------------------------------------------------- members
@app.get("/v1/members/{golden_id}")
def get_member(golden_id: str, p=Depends(principal)):
    g = store.get_member(p["tenant"], golden_id)
    if not g:
        raise HTTPException(404, "member not found")
    store.audit(p["tenant"], p["user"], "member.view", golden_id)
    g["outcomes"] = store.list_outcomes(p["tenant"], golden_id)
    return public_member(g)


@app.get("/v1/members")
def list_members(care_manager: Optional[str] = None, gap: Optional[str] = Query(None, pattern="^(CBP|COL-E)$"),
                 include_suppressed: bool = True, p=Depends(principal)):
    rows = store.list_members(p["tenant"], care_manager=care_manager, gap=gap, include_suppressed=include_suppressed)
    return {"count": len(rows), "members": [public_member(r) for r in rows], **freshness(p["tenant"])}


class SearchBody(BaseModel):
    name: Optional[str] = Field(None, max_length=100)
    care_manager: Optional[str] = None
    gap: Optional[str] = Field(None, pattern="^(CBP|COL-E)$")
    include_suppressed: bool = True


@app.post("/v1/members/search")
def search_members(body: SearchBody, p=Depends(principal)):
    """Name search lives in a POST body so names never land in URLs or access logs."""
    rows = store.list_members(p["tenant"], care_manager=body.care_manager, gap=body.gap,
                              name=body.name, include_suppressed=body.include_suppressed)
    return {"count": len(rows), "members": [public_member(r) for r in rows]}


# ----------------------------------------------------------------- worklist
@app.get("/v1/worklist")
def worklist(care_manager: Optional[str] = None, include_deferred: bool = False,
             limit: int = Query(50, ge=1, le=500), p=Depends(principal)):
    cm = care_manager
    if p["role"] == "care_manager":
        if cm and cm != p["user"]:
            raise HTTPException(403, "care managers can only view their own worklist")
        cm = p["user"]
    if not cm:
        raise HTTPException(400, "care_manager is required")
    members = store.list_members(p["tenant"], care_manager=cm, include_suppressed=False)
    rows = priority.rank(members, now_clock(), include_deferred=include_deferred)
    return {"care_manager": cm, "as_of": AS_OF, "count": len(rows), "items": rows[:limit],
            "rule": "100*open_gaps + 10*risk_tier + min(days_since_contact,90)/3; "
                    "excluded: deceased, do_not_contact, no usable phone, no open gaps; "
                    "deferred 7d after unreached attempt, 30d after reached/refused",
            **freshness(p["tenant"])}


# ----------------------------------------------------------------- outcomes
class OutcomeBody(BaseModel):
    outcome: str = Field(..., pattern="^(reached|voicemail|no_answer|wrong_number|refused)$")
    contacted_at: Optional[datetime] = None
    notes: Optional[str] = Field(None, max_length=1000)


@app.post("/v1/members/{golden_id}/outcomes", status_code=201)
def post_outcome(golden_id: str, body: OutcomeBody, p=Depends(principal),
                 idempotency_key: Optional[str] = Header(None, max_length=100)):
    g = store.get_member(p["tenant"], golden_id)
    if not g:
        raise HTTPException(404, "member not found")
    ts = (body.contacted_at or datetime.now(timezone.utc)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    r = store.add_outcome(p["tenant"], golden_id, body.outcome, ts, p["user"], body.notes, idempotency_key)
    jlog("outcome_saved", outcome_id=r["outcome_id"], replayed=r["replayed"])
    warning = "member is suppressed (deceased/do_not_contact); outcome stored for audit" if g["suppressed"] else None
    return {k: v for k, v in r.items() if k != "tenant_id"} | {"warning": warning}


# ----------------------------------------------------------------- admin / ingest
@app.post("/v1/admin/ingest/{kind}")
async def ingest(kind: str, request: Request, file_name: str = "upload.json", p=Depends(admin)):
    if kind not in ("members", "claims"):
        raise HTTPException(400, "kind must be members or claims")
    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(400, "body must be JSON")
    r = store.ingest(p["tenant"], SOURCE, kind, payload, file_name, actor=p["user"])
    log_ingest(r)
    return JSONResponse(r, status_code=200 if r["status"] == "succeeded" else 422)


@app.get("/v1/admin/status")
def admin_status(p=Depends(admin)):
    t = p["tenant"]
    return {"tenant": t, **store.status(t), "issues": store.issues(t), "runs": store.runs(t),
            "rejected": store.rejected(t)}


@app.get("/admin", response_class=HTMLResponse)
def admin_page(key: Optional[str] = None, x_api_key: Optional[str] = Header(None)):
    """Minimal read-only status page. Shows counts only - no member PHI."""
    p = API_KEYS.get(x_api_key or key or "")
    if not p or p["role"] != "admin":
        return HTMLResponse("<h3>401 - append ?key=&lt;admin key&gt; or send X-API-Key</h3>", status_code=401)
    t = p["tenant"]
    s = store.status(t)
    esc = lambda v: html.escape(str(v))
    table = lambda rows, cols: (
        "<table><tr>" + "".join(f"<th>{c}</th>" for c in cols) + "</tr>" +
        "".join("<tr>" + "".join(f"<td>{esc(r.get(c))}</td>" for c in cols) + "</tr>" for r in rows) + "</table>")
    body = f"""<html><head><title>SV ACN ingest status</title><style>
body{{font-family:sans-serif;margin:2em}}table{{border-collapse:collapse;margin-bottom:2em}}
td,th{{border:1px solid #ccc;padding:4px 8px;font-size:13px}}th{{background:#eee}}</style></head><body>
<h2>Sierra Vista ACN - ingest status ({esc(t)})</h2>
<h3>Counts</h3>{table([s], list(s.keys()))}
<h3>Data-quality issues (kept, flagged)</h3>{table(store.issues(t), ["field", "issue", "n"])}
<h3>Ingest runs</h3>{table(store.runs(t), ["run_id", "kind", "file_name", "status", "started_at", "rows_in",
                                            "rows_new", "rows_duplicate", "rows_rejected", "rows_with_issues", "error"])}
<h3>Rejected rows (dead letter)</h3>{table(store.rejected(t), ["run_id", "row_index", "reason", "source_member_id"])}
</body></html>"""
    return HTMLResponse(body)
