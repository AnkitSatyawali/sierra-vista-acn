"""SQLite store. Every table is keyed by tenant_id; every query filters on it.

Raw layer (append-only, deduped by content hash)  -> golden layer (derived,
rebuilt per affected member inside the same transaction as the raw insert).
"""
from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from . import merge

SCHEMA = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS raw_member (
  tenant_id TEXT NOT NULL, source TEXT NOT NULL, source_member_id TEXT NOT NULL,
  content_hash TEXT NOT NULL, event_time TEXT NOT NULL, record TEXT NOT NULL,
  first_run_id TEXT NOT NULL,
  PRIMARY KEY (tenant_id, source, source_member_id, content_hash));
CREATE TABLE IF NOT EXISTS raw_claim (
  tenant_id TEXT NOT NULL, source TEXT NOT NULL, source_member_id TEXT NOT NULL,
  content_hash TEXT NOT NULL, record TEXT NOT NULL, first_run_id TEXT NOT NULL,
  PRIMARY KEY (tenant_id, source, source_member_id, content_hash));
CREATE TABLE IF NOT EXISTS golden_member (
  tenant_id TEXT NOT NULL, golden_id TEXT NOT NULL, source TEXT NOT NULL,
  source_member_id TEXT NOT NULL, care_manager TEXT, suppressed INTEGER NOT NULL,
  doc TEXT NOT NULL, updated_at TEXT NOT NULL,
  PRIMARY KEY (tenant_id, golden_id));
CREATE UNIQUE INDEX IF NOT EXISTS ux_golden_src ON golden_member(tenant_id, source, source_member_id);
CREATE INDEX IF NOT EXISTS ix_golden_cm ON golden_member(tenant_id, care_manager);
CREATE TABLE IF NOT EXISTS outcome (
  tenant_id TEXT NOT NULL, outcome_id TEXT NOT NULL, golden_id TEXT NOT NULL,
  outcome TEXT NOT NULL, contacted_at TEXT NOT NULL, logged_by TEXT NOT NULL,
  logged_at TEXT NOT NULL, notes TEXT, idempotency_key TEXT,
  PRIMARY KEY (tenant_id, outcome_id));
CREATE UNIQUE INDEX IF NOT EXISTS ux_outcome_idem ON outcome(tenant_id, idempotency_key);
CREATE INDEX IF NOT EXISTS ix_outcome_member ON outcome(tenant_id, golden_id);
CREATE TABLE IF NOT EXISTS ingest_run (
  tenant_id TEXT NOT NULL, run_id TEXT NOT NULL, source TEXT NOT NULL, kind TEXT NOT NULL,
  file_name TEXT, file_hash TEXT, started_at TEXT NOT NULL, finished_at TEXT,
  status TEXT NOT NULL, rows_in INTEGER DEFAULT 0, rows_new INTEGER DEFAULT 0,
  rows_duplicate INTEGER DEFAULT 0, rows_rejected INTEGER DEFAULT 0,
  rows_with_issues INTEGER DEFAULT 0, error TEXT,
  PRIMARY KEY (tenant_id, run_id));
CREATE TABLE IF NOT EXISTS rejected_row (
  tenant_id TEXT NOT NULL, run_id TEXT NOT NULL, row_index INTEGER NOT NULL,
  reason TEXT NOT NULL, source_member_id TEXT, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS data_issue (
  tenant_id TEXT NOT NULL, source TEXT NOT NULL, source_member_id TEXT NOT NULL,
  field TEXT NOT NULL, issue TEXT NOT NULL,
  PRIMARY KEY (tenant_id, source, source_member_id, field, issue));
CREATE TABLE IF NOT EXISTS audit (
  tenant_id TEXT NOT NULL, at TEXT NOT NULL, actor TEXT NOT NULL,
  action TEXT NOT NULL, golden_id TEXT, detail TEXT);
"""


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


class Store:
    def __init__(self, path: str, measurement_year: int = 2026, as_of: str = "2026-12-16",
                 accepted_schemas: Tuple[str, ...] = ("v1", "v2")):
        self.path = path
        # Config switch (SV_MEMBER_SCHEMAS): rollback = drop 'v2'; post-cutover = drop 'v1'.
        self.accepted_schemas = tuple(accepted_schemas)
        self.measurement_year = measurement_year
        self.as_of = as_of
        self._lock = threading.Lock()  # single writer; SQLite WAL allows concurrent readers
        self.conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    # ------------------------------------------------------------------ ingest
    def ingest(self, tenant_id: str, source: str, kind: str, payload: Any,
               file_name: str, actor: str = "system") -> Dict[str, Any]:
        """Ingest one export file atomically. Whole file commits or nothing does."""
        run_id = "run_" + uuid.uuid4().hex[:12]
        file_hash = merge.canonical_hash(payload)
        stats = {"rows_in": 0, "rows_new": 0, "rows_duplicate": 0, "rows_rejected": 0, "rows_with_issues": 0}
        with self._lock:
            self.conn.execute(
                "INSERT INTO ingest_run(tenant_id,run_id,source,kind,file_name,file_hash,started_at,status)"
                " VALUES (?,?,?,?,?,?,?, 'running')",
                (tenant_id, run_id, source, kind, file_name, file_hash, _now()))
            try:
                self.conn.execute("BEGIN IMMEDIATE")
                schema = merge.detect_schema(payload) if kind == "members" else "v1"
                if schema not in self.accepted_schemas:
                    raise ValueError(f"schema {schema} disabled by SV_MEMBER_SCHEMAS")
                rows_key = "records" if schema == "v2" else "data"
                if not isinstance(payload, dict) or not isinstance(payload.get(rows_key), list):
                    raise ValueError(f"payload must be an object with a '{rows_key}' array")
                stats["schema"] = schema
                touched = set()
                for i, row in enumerate(payload[rows_key]):
                    stats["rows_in"] += 1
                    try:
                        if kind == "members":
                            mid, new = self._ingest_member(tenant_id, source, run_id, payload, row, stats)
                        elif kind == "claims":
                            mid, new = self._ingest_claim(tenant_id, source, run_id, row)
                        else:
                            raise ValueError(f"unknown kind {kind}")
                    except merge.RejectRow as e:
                        stats["rows_rejected"] += 1
                        if str(e).startswith("v2_mapping:"):
                            stats["v2_mapping_failures"] = stats.get("v2_mapping_failures", 0) + 1
                        sid = row.get("member_id") if isinstance(row, dict) else None
                        if sid is None and isinstance(row, dict) and isinstance(row.get("subject"), dict):
                            sid = row["subject"].get("id")
                        self.conn.execute(
                            "INSERT INTO rejected_row VALUES (?,?,?,?,?,?)",
                            (tenant_id, run_id, i, str(e), sid if isinstance(sid, str) else None,
                             json.dumps(row, default=str)))
                        continue
                    stats["rows_new" if new else "rows_duplicate"] += 1
                    if new:
                        touched.add(mid)
                for mid in sorted(touched):
                    self._rebuild(tenant_id, source, mid)
                self.conn.execute("COMMIT")
                status, err = "succeeded", None
            except Exception as e:  # partial failure -> nothing from this file is visible
                self.conn.execute("ROLLBACK")
                status, err = "failed", f"{type(e).__name__}: {e}"
            self.conn.execute(
                "UPDATE ingest_run SET finished_at=?, status=?, rows_in=?, rows_new=?, rows_duplicate=?,"
                " rows_rejected=?, rows_with_issues=?, error=? WHERE tenant_id=? AND run_id=?",
                (_now(), status, stats["rows_in"], stats["rows_new"], stats["rows_duplicate"],
                 stats["rows_rejected"], stats["rows_with_issues"], err, tenant_id, run_id))
            if status == "failed":
                # Rejected rows of a rolled-back run were rolled back too; keep the run record only.
                pass
        return {"run_id": run_id, "status": status, "error": err, **stats}

    def _ingest_member(self, tenant_id, source, run_id, payload, row, stats):
        if merge.detect_schema(payload) == "v2":
            # v2 carries a per-row event time; map to v1 shape, then reuse validation.
            v1_row, event_time = merge.v2_to_v1(row)
            rec, issues = merge.validate_member(v1_row)
        else:
            rec, issues = merge.validate_member(row)
            # Event time = source snapshot time (v1 export has no per-row updated_at).
            event_time = str(payload.get("snapshot_date") or "")
            if not event_time:
                raise merge.RejectRow("missing_snapshot_date")
        h = merge.canonical_hash({"event_time": event_time, "record": rec})
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO raw_member VALUES (?,?,?,?,?,?,?)",
            (tenant_id, source, rec["member_id"], h, event_time, json.dumps(rec), run_id))
        for field, issue in issues:
            self.conn.execute("INSERT OR IGNORE INTO data_issue VALUES (?,?,?,?,?)",
                              (tenant_id, source, rec["member_id"], field, issue))
        if issues:
            stats["rows_with_issues"] += 1
        return rec["member_id"], cur.rowcount == 1

    def _ingest_claim(self, tenant_id, source, run_id, row):
        rec = merge.validate_claim(row)
        h = merge.canonical_hash(rec)
        cur = self.conn.execute(
            "INSERT OR IGNORE INTO raw_claim VALUES (?,?,?,?,?,?)",
            (tenant_id, source, rec["member_id"], h, json.dumps(rec), run_id))
        return rec["member_id"], cur.rowcount == 1

    def _rebuild(self, tenant_id: str, source: str, mid: str) -> None:
        versions = [
            {"event_time": r["event_time"], "content_hash": r["content_hash"], "source": source,
             "record": json.loads(r["record"])}
            for r in self.conn.execute(
                "SELECT * FROM raw_member WHERE tenant_id=? AND source=? AND source_member_id=?",
                (tenant_id, source, mid))]
        claims = [
            {"content_hash": r["content_hash"], "source": source, "record": json.loads(r["record"])}
            for r in self.conn.execute(
                "SELECT * FROM raw_claim WHERE tenant_id=? AND source=? AND source_member_id=?",
                (tenant_id, source, mid))]
        g = merge.build_golden(versions, claims, self.measurement_year, self.as_of)
        if g is None:
            return  # claims-only for now; built once demographics arrive
        gid = merge.golden_id_for(tenant_id, source, mid)
        g["golden_id"] = gid
        self.conn.execute(
            "INSERT INTO golden_member VALUES (?,?,?,?,?,?,?,?)"
            " ON CONFLICT(tenant_id, golden_id) DO UPDATE SET care_manager=excluded.care_manager,"
            " suppressed=excluded.suppressed, doc=excluded.doc, updated_at=excluded.updated_at",
            (tenant_id, gid, source, mid, g.get("care_manager"), int(g["suppressed"]),
             json.dumps(g, sort_keys=True), _now()))

    # ------------------------------------------------------------------ reads
    def _with_outcomes(self, tenant_id: str, g: Dict[str, Any]) -> Dict[str, Any]:
        """Overlay the latest logged outcome (by contact time) onto the golden record."""
        r = self.conn.execute(
            "SELECT outcome, contacted_at FROM outcome WHERE tenant_id=? AND golden_id=?"
            " ORDER BY contacted_at DESC, outcome_id LIMIT 1", (tenant_id, g["golden_id"])).fetchone()
        if r and (g.get("last_contact_at") is None or r["contacted_at"] > g["last_contact_at"]):
            g["last_contact_at"] = r["contacted_at"]
            g["last_contact_outcome"] = r["outcome"]
            g.setdefault("lineage", {})["last_contact_at"] = {"source": "sv-outcomes", "event_time": r["contacted_at"]}
        return g

    def get_member(self, tenant_id: str, golden_id: str) -> Optional[Dict[str, Any]]:
        r = self.conn.execute("SELECT doc FROM golden_member WHERE tenant_id=? AND golden_id=?",
                              (tenant_id, golden_id)).fetchone()
        return self._with_outcomes(tenant_id, json.loads(r["doc"])) if r else None

    def list_members(self, tenant_id: str, care_manager: Optional[str] = None,
                     gap: Optional[str] = None, name: Optional[str] = None,
                     include_suppressed: bool = True) -> List[Dict[str, Any]]:
        sql = "SELECT doc FROM golden_member WHERE tenant_id=?"
        args: List[Any] = [tenant_id]
        if care_manager:
            sql += " AND care_manager=?"
            args.append(care_manager)
        if not include_suppressed:
            sql += " AND suppressed=0"
        sql += " ORDER BY golden_id"
        out = []
        for r in self.conn.execute(sql, args):
            g = json.loads(r["doc"])
            if gap and gap not in g["open_gaps"]:
                continue
            if name:
                full = f"{g.get('first_name') or ''} {g.get('last_name') or ''}".lower()
                if name.lower() not in full:
                    continue
            out.append(self._with_outcomes(tenant_id, g))
        return out

    # ---------------------------------------------------------------- outcomes
    def add_outcome(self, tenant_id: str, golden_id: str, outcome: str, contacted_at: str,
                    logged_by: str, notes: Optional[str], idempotency_key: Optional[str]) -> Dict[str, Any]:
        with self._lock:
            if idempotency_key:
                r = self.conn.execute("SELECT * FROM outcome WHERE tenant_id=? AND idempotency_key=?",
                                      (tenant_id, idempotency_key)).fetchone()
                if r:
                    return {**dict(r), "replayed": True}
            oid = "oc_" + uuid.uuid4().hex[:16]
            row = (tenant_id, oid, golden_id, outcome, contacted_at, logged_by, _now(), notes, idempotency_key)
            self.conn.execute("BEGIN IMMEDIATE")
            self.conn.execute("INSERT INTO outcome VALUES (?,?,?,?,?,?,?,?,?)", row)
            self.conn.execute("INSERT INTO audit VALUES (?,?,?,?,?,?)",
                              (tenant_id, _now(), logged_by, "outcome.create", golden_id,
                               json.dumps({"outcome_id": oid, "outcome": outcome})))
            self.conn.execute("COMMIT")
        cols = ["tenant_id", "outcome_id", "golden_id", "outcome", "contacted_at", "logged_by",
                "logged_at", "notes", "idempotency_key"]
        return {**dict(zip(cols, row)), "replayed": False}

    def list_outcomes(self, tenant_id: str, golden_id: str) -> List[Dict[str, Any]]:
        return [dict(r) for r in self.conn.execute(
            "SELECT outcome_id, outcome, contacted_at, logged_by, logged_at FROM outcome"
            " WHERE tenant_id=? AND golden_id=? ORDER BY contacted_at DESC", (tenant_id, golden_id))]

    def audit(self, tenant_id: str, actor: str, action: str, golden_id: Optional[str] = None,
              detail: Optional[Dict[str, Any]] = None) -> None:
        self.conn.execute("INSERT INTO audit VALUES (?,?,?,?,?,?)",
                          (tenant_id, _now(), actor, action, golden_id, json.dumps(detail or {})))

    # ------------------------------------------------------------------ status
    def status(self, tenant_id: str) -> Dict[str, Any]:
        q = lambda sql: self.conn.execute(sql, (tenant_id,)).fetchone()[0]
        last_ok = self.conn.execute(
            "SELECT finished_at FROM ingest_run WHERE tenant_id=? AND status='succeeded'"
            " ORDER BY finished_at DESC LIMIT 1", (tenant_id,)).fetchone()
        data_as_of = q("SELECT MAX(event_time) FROM raw_member WHERE tenant_id=?")
        return {
            "golden_members": q("SELECT COUNT(*) FROM golden_member WHERE tenant_id=?"),
            "suppressed_members": q("SELECT COUNT(*) FROM golden_member WHERE tenant_id=? AND suppressed=1"),
            "raw_member_versions": q("SELECT COUNT(*) FROM raw_member WHERE tenant_id=?"),
            "raw_claims": q("SELECT COUNT(*) FROM raw_claim WHERE tenant_id=?"),
            "outcomes": q("SELECT COUNT(*) FROM outcome WHERE tenant_id=?"),
            "rejected_rows": q("SELECT COUNT(*) FROM rejected_row WHERE tenant_id=?"),
            "data_issues": q("SELECT COUNT(*) FROM data_issue WHERE tenant_id=?"),
            "last_successful_ingest_at": last_ok[0] if last_ok else None,
            "source_data_as_of": data_as_of,
        }

    def runs(self, tenant_id: str, limit: int = 50) -> List[Dict[str, Any]]:
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM ingest_run WHERE tenant_id=? ORDER BY started_at DESC LIMIT ?", (tenant_id, limit))]

    def rejected(self, tenant_id: str, limit: int = 100) -> List[Dict[str, Any]]:
        # payload intentionally excluded from API/admin output (may contain PHI)
        return [dict(r) for r in self.conn.execute(
            "SELECT run_id, row_index, reason, source_member_id FROM rejected_row WHERE tenant_id=?"
            " ORDER BY rowid DESC LIMIT ?", (tenant_id, limit))]

    def issues(self, tenant_id: str) -> List[Dict[str, Any]]:
        return [dict(r) for r in self.conn.execute(
            "SELECT field, issue, COUNT(*) AS n FROM data_issue WHERE tenant_id=? GROUP BY field, issue"
            " ORDER BY n DESC", (tenant_id,))]

    def ping(self) -> bool:
        return self.conn.execute("SELECT 1").fetchone()[0] == 1
