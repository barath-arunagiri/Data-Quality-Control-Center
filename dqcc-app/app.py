# DQCC — Data Quality Control Center (POC, Databricks Free Edition)
# No-code data quality monitoring over Unity Catalog.
# Wireframe: "dqcc_dashboard wireframe sample" (3-table POC scope).
# Metric semantics mirror the validated DQCC_04_Rule_Execution_Engine
# notebook (TC-05/TC-06/TC-07 PASS on 2026-12-02).

import json
import os
import re
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

from flask import Flask, redirect, render_template, request, session, abort

from databricks.sdk import WorkspaceClient

app = Flask(__name__)
app.secret_key = os.environ.get("DQCC_SESSION_SECRET", "dqcc-poc-session-secret")  # set via app env var in production

CATALOG = os.environ.get("DQCC_CATALOG", "dqcc")
SCHEMA = os.environ.get("DQCC_SCHEMA", "retail_raw")
WAREHOUSE_ID = os.environ.get("DQCC_WAREHOUSE_ID", "44fbc7ba6e28fe8c")
AI_MODEL = "system.ai.gpt-oss-120b"
FRESHNESS_SLA_DAYS = 7  # D4 (proposed)

MONITOR_TABLE = f"{CATALOG}.dqcc_config.monitors"
SETTINGS_TABLE = f"{CATALOG}.dqcc_config.table_settings"
RESULTS_TABLE = f"{CATALOG}.dqcc_results.monitor_results"
APP_USERS_TABLE = f"{CATALOG}.dqcc_config.app_users"

WARNING_MULTIPLIER = 2.0  # D1 (proposed): warning band = threshold .. 2x threshold
CREDIT = {"pass": 1.0, "warning": 0.5, "fail": 0.0}  # D1 (proposed): warning earns half weight

SEVERITIES = ["low", "medium", "high", "critical"]
SCHEDULES = ["on-demand", "hourly", "4h", "12h", "daily"]
STATUS_CLASSES = {"pass": "pass", "warning": "warn", "fail": "fail", "execution_error": "err"}

# In-app login roles (DQCC_05 sections 1, 2 and 6) — aligned with the URS
# roles matrix (Viewer / Data Steward / Data Ops / Data Engineer, plus a
# Platform Admin for grants). Rank orders authority; self-select roles need
# no grant, gated roles require an active grant in app_users.
# NOTE: capability checks are NOT purely rank-based — proposing monitors and
# editing weights belong to the AUTHOR roles (steward/engineer/admin) while
# Data Ops outranks the steward but must not author monitors (URS matrix).
ROLES = {
    "Viewer": {
        "rank": 1, "self_select": True,
        "summary": "Read-only: dashboard scores, alerts, run history, generated SQL — plus AI auto-diagnose on failures.",
        "resp": ["View overall/table DQ scores and trend", "Triage the active-alerts feed",
                 "Inspect per-monitor results, evidence and generated SQL", "Review run history",
                 "Trigger AI auto-diagnose on a failed check (advisory only)",
                 "Cannot run checks, author or change monitors"],
    },
    "Data Steward": {
        "rank": 2, "self_select": True,
        "summary": "Domain persona: proposes monitors (pending only) and may adjust monitor weights — sees own domain only.",
        "resp": ["See catalogs, tables and alerts for the OWN DOMAIN only",
                 "Propose monitors via the no-code form (saved PENDING, never scores)",
                 "Change monitor WEIGHT only (threshold changes need an engineer)",
                 "Trigger AI auto-diagnose (advisory only)",
                 "Cannot run checks, change schedules, deploy or remove monitors"],
    },
    "Data Ops": {
        "rank": 3, "self_select": False,
        "summary": "Operational persona: runs checks on demand and manages schedules — cannot author or modify monitors.",
        "resp": ["Run all checks / per-table checks on demand",
                 "Change per-table schedules",
                 "Trigger AI auto-diagnose", "Cannot add, edit, deploy or remove monitors"],
    },
    "Data Engineer": {
        "rank": 4, "self_select": False,
        "summary": "Gate authority: deploys, cancels, removes monitors; owns weights, thresholds, severities and the catalogue.",
        "resp": ["Deploy / cancel / remove monitors (approval gate: pending to deployed)",
                 "Change monitor weight AND threshold", "See all catalogs and tables",
                 "Own the metric catalogue and scoring scheme",
                 "Trigger AI auto-diagnose"],
    },
    "Platform Admin": {
        "rank": 5, "self_select": False,
        "summary": "Workspace administrator: full authority plus in-app user access management. No password — identity is the workspace login.",
        "resp": ["Grant and revoke in-app roles for users (Users page)",
                 "Everything the Data Engineer can do",
                 "App deployment (Git), UC grants and warehouse management (outside the app)"],
    },
}

AUTHOR_ROLES = ("Data Steward", "Data Engineer", "Platform Admin")  # may propose/weight-edit (not Data Ops)

# No-code monitor catalogue (mirrors the DQ rule catalogue, deliverable 04).
METRICS = {
    "null_percent": "share of NULL values in a column (%)",
    "duplicate_count": "repeated values of a key column",
    "uniqueness": "repeated values of a key column (alias of duplicate_count)",
    "format_validity": "values matching a regex",
    "range_validity": "numeric min/max bounds",
    "domain_validity": "values from an allowed list",
    "consistency": "value equals product of factor columns (tolerance)",
    "referential_integrity": "keys exist in a parent table",
    "freshness": "days since the most recent record (max age)",
    "schema_check": "table-level: columns/types match expectation",
    "row_count": "table-level: row count within bounds",
    # engine v1.1 extended metrics (DQCC_03 section 2a)
    "null_count": "absolute count of NULL values in a column",
    "blank_count": "non-null empty or whitespace-only strings",
    "duplicate_percent": "share of rows that are duplicate keys (%)",
    "distinct_count": "distinct values (pass when at least threshold)",
    "negative_count": "numeric values below zero",
    "last_updated_time": "hours since the column's most recent value",
    "freshness_delay": "hours between the business timestamp and ingestion",
    "row_count_deviation": "table-level: % deviation from an expected row count",
}

MONITOR_COLS = ["monitor_id", "table_name", "metric", "column_name", "threshold",
                "weight", "severity", "params", "status", "created_at", "updated_at"]
# Edit Monitor modal: proposed values live beside the active ones in the same
# row; the deployed configuration keeps running until an engineer deploys the
# proposal (the existing deployment confirmation is the approval gate).
PENDING_EDIT_COLS = ["pending_threshold", "pending_weight", "pending_severity",
                     "proposed_by", "proposed_at"]
RESULT_COLS = ["run_id", "monitor_id", "table_name", "metric", "column_name",
               "threshold", "observed_value", "status", "weight", "severity",
               "evidence", "error", "executed_at"]

w = WorkspaceClient()  # Databricks Apps inject host + OAuth token


# ---------------- helpers ----------------


def q(sql):
    """Run one SQL statement on the serverless warehouse; poll until done."""
    r = w.api_client.do("POST", "/api/2.0/sql/statements", body={
        "statement": sql, "warehouse_id": WAREHOUSE_ID,
        "wait_timeout": "10s", "disposition": "INLINE", "format": "JSON_ARRAY"})
    waited = 0
    while (r.get("status") or {}).get("state") in ("PENDING", "RUNNING") and waited < 180:
        time.sleep(2)
        waited += 2
        r = w.api_client.do("GET", f"/api/2.0/sql/statements/{r['statement_id']}")
    state = (r.get("status") or {}).get("state")
    if state != "SUCCEEDED":
        msg = ((r.get("status") or {}).get("error") or {}).get("message") or state
        raise RuntimeError(f"statement {state}: {msg}")
    return (r.get("result") or {}).get("data_array") or []


def esc(value):
    return str(value).replace("'", "''")


def ident(name):
    """Validate an identifier coming from config or forms (injection guard)."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(name or "")):
        raise ValueError(f"invalid identifier: {name!r}")
    return str(name)


def now_str():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def cur_catalog():
    """Active DQCC catalog chosen at login; falls back to the app default (DQCC_CATALOG)."""
    cat = session.get("catalog")
    if cat and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(cat)):
        return str(cat)
    return CATALOG


_DQCC_CATALOGS_CACHE = {"at": 0.0, "cats": None}


def dqcc_catalogs():
    """Catalogs visible to the app that contain a DQCC deployment (dqcc_config schema), cached 10 min."""
    now = time.time()
    if _DQCC_CATALOGS_CACHE["cats"] and now - _DQCC_CATALOGS_CACHE["at"] < 600:
        return _DQCC_CATALOGS_CACHE["cats"]
    cats = []
    try:
        for row in q("SHOW CATALOGS"):
            name = str(row[0])
            if name == "system" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                continue
            try:
                if q(f"SELECT 1 FROM `{name}`.information_schema.schemata "
                     f"WHERE schema_name = 'dqcc_config' LIMIT 1"):
                    cats.append(name)
            except Exception:
                continue
    except Exception:
        pass
    _DQCC_CATALOGS_CACHE.update({"at": now, "cats": cats or [CATALOG]})
    return _DQCC_CATALOGS_CACHE["cats"]


def fq(table):
    return f"`{cur_catalog()}`.`{SCHEMA}`.`{ident(table)}`"


def sqlval(v):
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return str(int(v))
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + esc(v) + "'"


# ---------------- config / results access ----------------


_MONITOR_EDIT_ENSURED = set()


def monitor_edit_history_table():
    return f"{cur_catalog()}.dqcc_config.monitor_edit_history"


def ensure_monitor_edit_support():
    """Pending-edit columns on monitors + edit-history audit table.
    Idempotent (ADD COLUMN / CREATE IF NOT EXISTS); never deletes or rewrites
    existing monitor records."""
    cat = cur_catalog()
    if cat in _MONITOR_EDIT_ENSURED:
        return
    for col, typ in (("pending_threshold", "DOUBLE"), ("pending_weight", "INT"),
                     ("pending_severity", "STRING"), ("proposed_by", "STRING"),
                     ("proposed_at", "STRING")):
        q(f"ALTER TABLE {cat}.dqcc_config.monitors ADD COLUMN IF NOT EXISTS {col} {typ}")
    q(f"CREATE TABLE IF NOT EXISTS {monitor_edit_history_table()} ("
      f"monitor_id STRING, table_name STRING, action STRING, "
      f"prev_threshold STRING, prev_weight STRING, prev_severity STRING, "
      f"new_threshold STRING, new_weight STRING, new_severity STRING, "
      f"actor STRING, at STRING)")
    _MONITOR_EDIT_ENSURED.add(cat)


def _log_monitor_edit(m, action, new_threshold, new_weight, new_severity, actor, at):
    """Audit row: keeps the previous (active) and modified values for every
    edit event (proposed / deployed / discarded)."""
    q(f"INSERT INTO {monitor_edit_history_table()} VALUES ("
      f"'{esc(m['monitor_id'])}', '{esc(m['table_name'])}', '{esc(action)}', "
      f"'{m['threshold']}', '{m['weight']}', '{esc(m['severity'])}', "
      f"'{new_threshold}', '{new_weight}', '{esc(new_severity)}', '{esc(actor)}', '{esc(at)}')")


def fetch_monitors(status=None, table=None, include_removed=False):
    ensure_monitor_edit_support()  # pending-edit columns must exist for the SELECT
    cols = MONITOR_COLS + PENDING_EDIT_COLS
    sql = f"SELECT {', '.join(cols)} FROM {cur_catalog()}.dqcc_config.monitors"
    conds = []
    if status:
        conds.append(f"status = '{esc(status)}'")
    elif not include_removed:  # removed monitors stay stored for audit but never surface
        conds.append("status != 'removed'")
    if table:
        conds.append(f"table_name = '{esc(table)}'")
    if conds:
        sql += " WHERE " + " AND ".join(conds)
    sql += " ORDER BY table_name, monitor_id"
    out = []
    for row in q(sql):
        d = dict(zip(cols, row))
        try:
            d["params"] = json.loads(d.get("params") or "{}")
        except ValueError:
            d["params"] = {}
        d["threshold"] = float(d["threshold"]) if d["threshold"] is not None else 0.0
        d["weight"] = int(d["weight"]) if d["weight"] is not None else 0
        d["pending_threshold"] = float(d["pending_threshold"]) if d["pending_threshold"] is not None else None
        d["pending_weight"] = int(d["pending_weight"]) if d["pending_weight"] is not None else None
        out.append(d)
    return out


def fetch_settings():
    return {r[0]: r[1] for r in q(f"SELECT table_name, schedule FROM {cur_catalog()}.dqcc_config.table_settings")}


# Alert triage states (wireframe: Open/Acknowledged/Investigating/Resolved).
# States are set manually by Data Ops+ and persist in dqcc_config.alert_states;
# the alert itself is still derived from failed/warning check results.
ALERT_STATES = ["Open", "Acknowledged", "Investigating", "Resolved"]


def ago_str(ts):
    """Humanised 'x min ago' from a 'YYYY-MM-DD HH:MM:SS' UTC timestamp."""
    try:
        dt = datetime.strptime(str(ts)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
    except ValueError:
        return str(ts)
    secs = max(0.0, (datetime.now(timezone.utc) - dt).total_seconds())
    if secs < 60:
        return "just now"
    if secs < 3600:
        return f"{int(secs // 60)} min ago"
    if secs < 86400:
        return f"{int(secs // 3600)} h ago"
    return f"{int(secs // 86400)} d ago"


def alert_states_table():
    return f"{cur_catalog()}.dqcc_config.alert_states"


def ensure_alert_states():
    q(f"CREATE TABLE IF NOT EXISTS {alert_states_table()} "
      f"(monitor_id STRING, state STRING, updated_by STRING, updated_at STRING)")


def fetch_alert_states():
    """monitor_id -> {'state', 'updated_at'} for manually triaged alerts (default Open)."""
    try:
        rows = q(f"SELECT monitor_id, state, updated_at FROM {alert_states_table()}")
    except Exception:  # table missing in an older DQCC deployment
        return {}
    return {r[0]: {"state": r[1], "updated_at": r[2]} for r in rows if r and r[0]}


def latest_results():
    """monitor_id -> latest result row (by executed_at)."""
    cols = ", ".join(f"r.{c}" for c in RESULT_COLS)
    rt = f"{cur_catalog()}.dqcc_results.monitor_results"
    sql = (f"SELECT {cols} FROM {rt} r "
           f"JOIN (SELECT monitor_id, MAX(executed_at) AS mx FROM {rt} "
           f"GROUP BY monitor_id) x ON r.monitor_id = x.monitor_id AND r.executed_at = x.mx")
    out = {}
    for row in q(sql):
        d = dict(zip(RESULT_COLS, row))
        d["observed_value"] = float(d["observed_value"]) if d["observed_value"] is not None else None
        d["threshold"] = float(d["threshold"]) if d["threshold"] is not None else None
        d["weight"] = int(d["weight"]) if d["weight"] is not None else 0
        out[d["monitor_id"]] = d
    return out


def compute_scores(monitors, results):
    """Weighted DQ score per the documented formula (catalogue section 6)."""
    total, earned = 0, 0.0
    counts = {"pass": 0, "warning": 0, "fail": 0, "execution_error": 0}
    for m in monitors:
        r = results.get(m["monitor_id"])
        if r is None:
            continue
        counts[r["status"]] = counts.get(r["status"], 0) + 1
        if r["status"] == "execution_error":
            continue  # D3 (proposed): excluded from score
        rw = int(r.get("weight") or 0)  # execution-time weight: score recomputes only on the next run
        wgt = rw if rw > 0 else m["weight"]
        total += wgt
        earned += wgt * CREDIT.get(r["status"], 0.0)
    return {"score": round(earned / total * 100, 1) if total else None,
            "counts": counts, "total_weight": total, "earned_weight": round(earned, 1)}


def run_history():
    """Per-run overall scores, oldest first (FR-11 run history)."""
    by_run = {}
    for run_id, mid, status, weight, executed_at in q(
            f"SELECT run_id, monitor_id, status, weight, executed_at FROM {cur_catalog()}.dqcc_results.monitor_results"):
        v = by_run.setdefault(run_id, {"executed_at": executed_at, "total": 0, "earned": 0.0})
        if status != "execution_error":
            v["total"] += int(weight or 0)
            v["earned"] += int(weight or 0) * CREDIT.get(status, 0.0)
    runs = sorted(by_run.items(), key=lambda kv: kv[1]["executed_at"])
    return [{"run_id": rid, "executed_at": v["executed_at"],
             "score": round(v["earned"] / v["total"] * 100, 1) if v["total"] else None}
            for rid, v in runs]


# ---------------- rule engine (SQL) ----------------


def build_sql(m):
    """The exact SQL the engine runs for a monitor (also shown read-only, FR-20)."""
    metric, col = m["metric"], m.get("column_name") or ""
    p = m.get("params") or {}
    t = fq(m["table_name"])
    if metric == "schema_check":
        return (f"SELECT column_name, LOWER(data_type) AS data_type FROM `{cur_catalog()}`.information_schema.columns "
                f"WHERE table_schema = '{SCHEMA}' AND table_name = '{esc(m['table_name'])}'")
    if metric == "null_percent":
        c = ident(col)
        return f"SELECT SUM(CASE WHEN {c} IS NULL THEN 1 ELSE 0 END) AS nulls, COUNT(*) AS total FROM {t}"
    if metric in ("duplicate_count", "uniqueness"):
        c = ident(col)
        return f"SELECT COUNT(*) AS total, COUNT({c}) AS non_null, COUNT(DISTINCT {c}) AS distinct_keys FROM {t}"
    if metric == "format_validity":
        c = ident(col)
        # DBSQL string literals consume backslash escapes: double them so the
        # regex engine receives the pattern verbatim (e.g. \. stays a literal dot).
        # Verified: without doubling, 'user@invalid' wrongly matches (3 vs 4 invalid).
        rx = str(p["regex"]).replace("'", "''").replace("\\", "\\\\")
        return (f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND NOT {c} RLIKE '{rx}' "
                f"THEN 1 END) AS invalid FROM {t}")
    if metric == "range_validity":
        c = ident(col)
        conds = []
        if p.get("min") is not None:
            conds.append(f"{c} < {float(p['min'])}")
        if p.get("max") is not None:
            conds.append(f"{c} > {float(p['max'])}")
        cond = " OR ".join(conds) or "FALSE"
        return f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND ({cond}) THEN 1 END) AS violations FROM {t}"
    if metric == "domain_validity":
        c = ident(col)
        vals = ", ".join("'" + esc(v.strip()) + "'" for v in str(p.get("allowed_values", "")).split(",") if v.strip())
        return f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND NOT {c} IN ({vals or 'NULL'}) THEN 1 END) AS violations FROM {t}"
    if metric == "consistency":
        vc = ident(p["value_col"])
        factors = " * ".join(ident(f) for f in p["factor_cols"])
        tol = float(p.get("tolerance", 0.0))
        return f"SELECT COUNT(CASE WHEN {vc} IS NOT NULL AND ABS({vc} - ({factors})) > {tol} THEN 1 END) AS violations FROM {t}"
    if metric == "referential_integrity":
        c = ident(col)
        ref = fq(p["ref_table"])
        rc = ident(p["ref_column"])
        return (f"SELECT COUNT(*) AS orphans FROM {t} s LEFT JOIN {ref} r ON s.{c} = r.{rc} "
                f"WHERE s.{c} IS NOT NULL AND r.{rc} IS NULL")
    if metric == "freshness":
        c = ident(col)
        return f"SELECT COALESCE(DATEDIFF(CURRENT_DATE(), CAST(MAX({c}) AS DATE)), 0) AS age_days FROM {t}"
    if metric == "row_count":
        return f"SELECT COUNT(*) AS row_count FROM {t}"
    if metric == "null_count":
        c = ident(col)
        return f"SELECT COUNT(CASE WHEN {c} IS NULL THEN 1 END) AS nulls FROM {t}"
    if metric == "blank_count":
        c = ident(col)
        return (f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND TRIM(CAST({c} AS STRING)) = '' THEN 1 END) "
                f"AS blanks FROM {t}")
    if metric == "duplicate_percent":
        c = ident(col)
        return (f"SELECT (COUNT(*) - COUNT(DISTINCT {c}) - CASE WHEN COUNT({c}) < COUNT(*) THEN 1 ELSE 0 END) "
                f"* 100.0 / NULLIF(COUNT(*), 0) AS duplicate_pct FROM {t}")
    if metric == "distinct_count":
        c = ident(col)
        return f"SELECT COUNT(DISTINCT {c}) AS distinct_values FROM {t}"
    if metric == "negative_count":
        c = ident(col)
        return f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND {c} < 0 THEN 1 END) AS negatives FROM {t}"
    if metric == "last_updated_time":
        c = ident(col)
        return (f"SELECT COALESCE(FLOOR((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - UNIX_TIMESTAMP(MAX({c}))) / 3600), 0) "
                f"AS age_hours, MAX({c}) AS last_value FROM {t}")
    if metric == "freshness_delay":
        c = ident(col)
        ing = ident(p.get("ingestion_column") or "ingestion_timestamp")
        return (f"SELECT COALESCE(MAX(FLOOR((UNIX_TIMESTAMP({ing}) - UNIX_TIMESTAMP({c})) / 3600)), 0) AS max_delay_hours, "
                f"COALESCE(ROUND(AVG(FLOOR((UNIX_TIMESTAMP({ing}) - UNIX_TIMESTAMP({c})) / 3600)), 2), 0) AS avg_delay_hours FROM {t}")
    if metric == "row_count_deviation":
        expected = float(p["expected_rows"])
        return f"SELECT ABS(COUNT(*) - {expected}) * 100.0 / NULLIF({expected}, 0) AS deviation_pct FROM {t}"
    raise ValueError(f"unsupported metric: {metric}")


def execute_metric(m):
    """Return (observed, evidence, sql). Never assumes sql succeeded."""
    metric = m["metric"]
    sql = build_sql(m)
    rows = q(sql)
    row = list(rows[0]) if rows else []
    row += [None] * (3 - len(row))
    p = m.get("params") or {}
    if metric == "schema_check":
        exp = p.get("expected") or []
        actual = {r[0]: (r[1] or "") for r in rows}
        missing = [name for name, _ in exp if name not in actual]
        mistyped = [name for name, fam in exp if name in actual and not actual[name].startswith(fam)]
        return float(len(missing) + len(mistyped)), {"missing": missing, "mistyped": mistyped}, sql
    if metric == "null_percent":
        nulls, total = int(row[0] or 0), int(row[1] or 0)
        pct = nulls / total * 100.0 if total else 0.0
        return pct, {"null_count": nulls, "total_rows": total}, sql
    if metric in ("duplicate_count", "uniqueness"):
        total, non_null, distinct = int(row[0] or 0), int(row[1] or 0), int(row[2] or 0)
        groups = distinct + (1 if non_null < total else 0)  # NULL counts as one distinct group (engine parity)
        return float(total - groups), {"total_rows": total, "distinct_keys": groups}, sql
    if metric == "format_validity":
        return float(row[0] or 0), {"regex": p.get("regex")}, sql
    if metric == "range_validity":
        return float(row[0] or 0), {"min": p.get("min"), "max": p.get("max")}, sql
    if metric == "domain_validity":
        return float(row[0] or 0), {"allowed_values": p.get("allowed_values")}, sql
    if metric == "consistency":
        return float(row[0] or 0), {"value_col": p.get("value_col"), "factor_cols": p.get("factor_cols")}, sql
    if metric == "referential_integrity":
        return float(row[0] or 0), {"ref_table": p.get("ref_table"), "ref_column": p.get("ref_column")}, sql
    if metric == "freshness":
        return float(row[0] or 0), {"max_age_days": m["threshold"]}, sql
    if metric == "row_count":
        return float(row[0] or 0), {"min_rows": p.get("min_rows"), "max_rows": p.get("max_rows")}, sql
    if metric == "null_count":
        return float(row[0] or 0), {"null_count": int(row[0] or 0)}, sql
    if metric == "blank_count":
        return float(row[0] or 0), {"blank_count": int(row[0] or 0)}, sql
    if metric == "duplicate_percent":
        return float(row[0] or 0), {"duplicate_percent": round(float(row[0] or 0), 4)}, sql
    if metric == "distinct_count":
        return float(row[0] or 0), {"distinct_count": int(row[0] or 0)}, sql
    if metric == "negative_count":
        return float(row[0] or 0), {"negative_count": int(row[0] or 0)}, sql
    if metric == "last_updated_time":
        return float(row[0] or 0), {"last_updated_at": str(row[1]), "age_hours": float(row[0] or 0)}, sql
    if metric == "freshness_delay":
        return float(row[0] or 0), {"max_delay_hours": float(row[0] or 0),
                                   "avg_delay_hours": float(row[1] or 0)}, sql
    if metric == "row_count_deviation":
        return float(row[0] or 0), {"expected_rows": p.get("expected_rows"),
                                   "deviation_percent": round(float(row[0] or 0), 4)}, sql
    raise ValueError(metric)


def evaluate(m, observed):
    if observed is None:
        return "execution_error"
    if m["metric"] == "row_count":
        lo, hi = (m.get("params") or {}).get("min_rows"), (m.get("params") or {}).get("max_rows")
        ok = (lo is None or observed >= float(lo)) and (hi is None or observed <= float(hi))
        return "pass" if ok else "fail"
    if m["metric"] == "distinct_count":  # higher-is-better: pass >= threshold, warning >= 50% of it
        if observed >= m["threshold"]:
            return "pass"
        if observed >= m["threshold"] * 0.5:
            return "warning"
        return "fail"
    if observed <= m["threshold"]:
        return "pass"
    if observed <= m["threshold"] * WARNING_MULTIPLIER:
        return "warning"
    return "fail"


def run_checks(tables=None):
    """Execute deployed monitors (optionally for given tables) and persist results."""
    run_id = uuid.uuid4().hex[:12]
    executed_at = now_str()
    mons = [m for m in fetch_monitors(status="deployed")
            if tables is None or m["table_name"] in tables]
    rows = []
    for m in mons:
        observed, evidence, error = None, {}, ""
        try:
            observed, evidence, _sql = execute_metric(m)
            status = evaluate(m, observed)
        except Exception as exc:  # execution errors are recorded, not raised (FR-19)
            status, error = "execution_error", str(exc)[:300]
        rows.append((run_id, m["monitor_id"], m["table_name"], m["metric"],
                     m.get("column_name") or "", m["threshold"], observed, status,
                     m["weight"], m["severity"], json.dumps(evidence), error, executed_at))
    if rows:
        values = ", ".join("(" + ", ".join(sqlval(v) for v in r) + ")" for r in rows)
        q(f"INSERT INTO {RESULTS_TABLE} ({', '.join(RESULT_COLS)}) VALUES {values}")
    return run_id, len(rows)


# ---------------- routes ----------------


@app.context_processor
def inject_globals():
    role = session.get("role")
    return {"catalog": cur_catalog(), "schema": SCHEMA, "klasses": STATUS_CLASSES,
            "current_user": session.get("user"), "current_role": role,
            "is_admin": role_rank(role) >= 5,
            "can_author": role in AUTHOR_ROLES,
            "can_run": role_rank(role) >= 3,
            "can_gate": role_rank(role) >= 4}


# ---------------- login & roles (DQCC_05 section 6) ----------------


def role_rank(role):
    return ROLES.get(role, {}).get("rank", 0)


def current_identity():
    """Workspace identity from the Databricks Apps forwarded headers (no password)."""
    email = (request.headers.get("X-Forwarded-Email")
             or request.headers.get("X-Forwarded-User")
             or "unknown@user").strip().lower()
    if not re.fullmatch(r"[a-z0-9._%+-]+@[a-z0-9.-]+", email):
        email = "unknown@user"
    username = request.headers.get("X-Forwarded-Preferred-Username") or email
    return email, username


def user_workspace_client():
    """WorkspaceClient acting as the logged-in app user (user authorization),
    or None when no user token was forwarded. Scoped to the app's configured
    user API scopes (default: read-only identity/permissions) — never log
    the token."""
    tok = request.headers.get("x-forwarded-access-token")
    if not tok:
        return None
    try:
        return WorkspaceClient(host=os.environ.get("DATABRICKS_HOST") or w.config.host, token=tok)
    except Exception:
        return None


def is_workspace_admin():
    """True when the logged-in user can manage this workspace. Verified with
    Databricks itself via the forwarded user token (permission summary, SCIM
    groups as fallback) — the app never decides on its own. Any failure falls
    back to False, so access then needs a manual Platform Admin grant."""
    uw = user_workspace_client()
    if uw is None:
        return False
    for path in ("/api/2.0/permissions/workspace", "/api/2.0/preview/permissions/workspace"):
        try:
            r = uw.api_client.do("GET", path)
            if (r or {}).get("permission_level") == "CAN_MANAGE":
                return True
        except Exception:
            pass
    try:
        me = uw.api_client.do("GET", "/api/2.0/preview/scim/v2/me")
        names = " ".join(str((g or {}).get("display") or (g or {}).get("value") or "")
                         for g in ((me or {}).get("groups") or []))
        if "admin" in names.lower():
            return True
    except Exception:
        pass
    return False


def ensure_platform_admin_grant(email):
    """Persist a Platform Admin grant in app_users for a verified workspace
    admin (granted_by='workspace-admin-auto'). Never downgrades, deactivates
    or resurrects: an existing row keeps its grantor/grant date and domain,
    and a row deactivated by an admin is never auto-reactivated."""
    try:
        ensure_app_users_columns()
        row = fetch_user_row(email)
        if row and row["status"] != "active":
            return  # deactivated by an admin — never auto-resurrect
        if row and row["role"] == "Platform Admin":
            return
        now = now_str()
        if row:
            q(f"UPDATE {APP_USERS_TABLE} SET role = 'Platform Admin', updated_at = '{now}' "
              f"WHERE lower(email) = '{esc(email)}' AND status = 'active'")
        else:
            q(f"INSERT INTO {APP_USERS_TABLE} (email, user_name, role, granted_by, granted_at, status, domain, updated_at) "
              f"VALUES ('{esc(email)}', '', 'Platform Admin', 'workspace-admin-auto', "
              f"'{now}', 'active', 'all', '{now}')")
    except Exception:
        pass


def fetch_grant(email):
    """(role, domain) of the latest active grant, or (None, None)."""
    rows = q(f"SELECT role, COALESCE(domain, 'all') FROM {APP_USERS_TABLE} "
             f"WHERE lower(email) = '{esc(email)}' AND status = 'active' "
             f"ORDER BY granted_at DESC LIMIT 1")
    return (rows[0][0], rows[0][1]) if rows and rows[0] else (None, None)


def ensure_app_users_columns():
    """Add user_name / updated_at to app_users if an older deployment lacks them
    (reuse the existing user-management table — no new backend table)."""
    try:
        q(f"ALTER TABLE {APP_USERS_TABLE} ADD COLUMN IF NOT EXISTS user_name STRING")
        q(f"ALTER TABLE {APP_USERS_TABLE} ADD COLUMN IF NOT EXISTS updated_at STRING")
    except Exception:
        pass


def fetch_user_row(email):
    """Latest app_users row for the email regardless of status, or None."""
    rows = q(f"SELECT email, COALESCE(user_name, ''), role, status, "
             f"COALESCE(domain, 'all'), granted_by, granted_at, "
             f"COALESCE(updated_at, granted_at) FROM {APP_USERS_TABLE} "
             f"WHERE lower(email) = '{esc(email)}' ORDER BY granted_at DESC LIMIT 1")
    if not rows:
        return None
    r = rows[0]
    return {"email": r[0], "user_name": r[1], "role": r[2], "status": r[3],
            "domain": r[4], "granted_by": r[5], "granted_at": r[6], "updated_at": r[7]}


_INACTIVE_CACHE = {"at": 0.0, "emails": set()}


def inactive_emails():
    """Emails marked inactive in app_users, cached 60s (mid-session lockout)."""
    now = time.time()
    if now - _INACTIVE_CACHE["at"] > 60:
        try:
            _INACTIVE_CACHE["emails"] = {str(r[0]).lower() for r in q(
                f"SELECT email FROM {APP_USERS_TABLE} WHERE status = 'inactive'")}
        except Exception:
            _INACTIVE_CACHE["emails"] = set()
        _INACTIVE_CACHE["at"] = now
    return _INACTIVE_CACHE["emails"]


def all_domains():
    """Selectable domains = the monitored tables (customers, products, sales)."""
    try:
        return sorted({m["table_name"] for m in fetch_monitors(include_removed=True)})
    except Exception:
        return []


def _clean_domains(raw):
    """'all' (explicit choice only) or a validated, deduplicated comma-separated
    domain list. An empty selection NEVER falls back to all domains — it is
    rejected, so nothing can silently grant unrestricted access."""
    parts = [p.strip() for p in (raw or "").split(",") if p.strip()]
    if not parts:
        raise ValueError("Select at least one domain, or explicitly choose All Domains")
    if parts == ["all"] or parts == ["__all__"]:
        return "all"
    if "all" in parts or "__all__" in parts:
        raise ValueError("All Domains cannot be combined with specific domains")
    for p in parts:
        ident(p)
    seen, out = set(), []
    for p in parts:
        if p not in seen:
            seen.add(p)
            out.append(p)
    return ",".join(out)


def require_rank(rank):
    """Gate a route by role authority (DQCC_05): 1 Viewer .. 5 Platform Admin."""
    if role_rank(session.get("role")) < rank:
        abort(403)


def require_author():
    """Author roles only: propose monitors / edit weights (URS matrix: Data Ops
    outranks the steward but must not author monitors)."""
    if session.get("role") not in AUTHOR_ROLES:
        abort(403)


# Metrics whose observed/threshold value is a share in percent (display-only:
# the engine, scoring and stored values are unchanged).
PERCENT_METRICS = {"null_percent", "duplicate_percent", "row_count_deviation"}


def fmt_observed(metric, value):
    """Human display for an observed or threshold value: percent metrics get a
    rounded % suffix; counts and day/hour metrics stay plain numbers."""
    if value is None:
        return "—"
    try:
        v = float(value)
    except (TypeError, ValueError):
        return str(value)
    if metric in PERCENT_METRICS:
        return f"{v:.1f}%"
    return f"{v:g}"


app.jinja_env.globals["fmt_obs"] = fmt_observed


def fmt_pct(v):
    """Score display: exactly one decimal place, e.g. 85.4%."""
    if v is None:
        return "—"
    try:
        return f"{float(v):.1f}%"
    except (TypeError, ValueError):
        return str(v)


app.jinja_env.globals["fmt_pct"] = fmt_pct


def allowed_domain():
    """Set of table names the session may see, or None for every table.
    Two layers: (1) assigned domains from the grant in app_users ('all' or a
    list — enforced for ANY role, URS matrix read-only-on-assigned-domains);
    (2) the chip selection on the dashboard (session 'sel_domains', None = no
    chip filter). Assignment is the ceiling — the chip selection can only
    narrow what the grant already allows."""
    dom = (session.get("domain") or "all").strip()
    granted = None
    if dom.lower() != "all":
        granted = {t.strip() for t in dom.split(",") if t.strip()}
    sel = session.get("sel_domains")
    if sel is None:
        return granted
    selset = {s for s in sel if s}
    if granted is None:
        return selset
    return granted & selset


def visible_tables(tables):
    dom = allowed_domain()
    return sorted(t for t in tables if dom is None or t in dom)


def require_table_visible(table):
    dom = allowed_domain()
    if dom is not None and table not in dom:
        abort(403)


@app.before_request
def login_gate():
    if request.endpoint in ("login", "logout", "static"):
        return
    if "role" not in session or "user" not in session:
        return redirect("/login")
    user = (session.get("user") or "").lower()
    if user and user in inactive_emails():
        session.clear()
        return redirect("/login?error=" + quote("Your access was deactivated — contact a Platform Admin."))


@app.errorhandler(403)
def forbidden(_e):
    return render_template("forbidden.html", current_role=session.get("role")), 403


@app.route("/login", methods=["GET", "POST"])
def login():
    email, username = current_identity()
    granted, granted_domain = fetch_grant(email)
    if is_workspace_admin():
        # workspace admins get the Platform Admin grant automatically — the
        # admin status is verified by Databricks via the forwarded user token,
        # and the grant is persisted in app_users like any manual grant.
        ensure_platform_admin_grant(email)
        g2, d2 = fetch_grant(email)
        granted, granted_domain = (g2, d2) if g2 else ("Platform Admin", "all")
    catalogs = dqcc_catalogs()
    error = None
    ensure_app_users_columns()
    try:
        urow = fetch_user_row(email)
    except Exception:
        urow = None
    inactive = bool(urow and urow["status"] == "inactive")
    if request.method == "POST":
        if inactive:
            error = "Your access was deactivated — contact a Platform Admin to reactivate it."
        else:
            chosen = request.form.get("role", "") or granted or ""
            catalog = request.form.get("catalog", CATALOG).strip()
            spec = ROLES.get(chosen)
            if not spec:
                error = "Unknown role."
            elif catalog not in catalogs:
                error = f"Catalog '{catalog}' has no DQCC deployment."
            elif not spec["self_select"] and role_rank(granted) < spec["rank"]:
                error = (f"'{chosen}' requires an access grant — request it from a Platform Admin "
                         f"(admins manage grants under Users).")
            else:
                session["user"] = email
                session["role"] = chosen
                session["catalog"] = catalog
                # assigned domains from the grant scope ANY role that logs in
                # with that grant; self-selected logins see every table.
                session["domain"] = granted_domain if granted_domain else "all"
                session["sel_domains"] = None  # chip filter starts at All Domains
                return redirect("/")
    return render_template("login.html", email=email, username=username,
                           granted=granted, roles=ROLES, error=error,
                           catalogs=catalogs, default_catalog=CATALOG)


@app.route("/logout")
def logout():
    session.clear()
    return redirect("/login")


@app.route("/users")
def users_page():
    require_rank(5)
    ensure_app_users_columns()
    rows = q(f"SELECT email, COALESCE(user_name, '') AS user_name, role, "
             f"COALESCE(domain, 'all') AS domain, granted_by, granted_at, status, "
             f"COALESCE(updated_at, granted_at) AS updated_at FROM {APP_USERS_TABLE} "
             f"ORDER BY status, role, email")
    users = [{"email": r[0], "user_name": r[1], "role": r[2], "domain": r[3],
              "granted_by": r[4], "granted_at": r[5], "status": r[6],
              "updated_at": r[7]} for r in rows]
    return render_template("users.html", users=users, roles=ROLES, domains=all_domains())


USER_STATUS = ("active", "inactive")


@app.route("/users/add", methods=["POST"])
def add_user():
    require_rank(5)
    ensure_app_users_columns()
    name = request.form.get("user_name", "").strip()
    email = request.form.get("email", "").strip().lower()
    role = request.form.get("role", "")
    status = request.form.get("status", "active")
    try:
        if not name:
            raise ValueError("user name is required")
        if not re.fullmatch(r"[a-z0-9._%+-]+@[a-z0-9.-]+", email):
            raise ValueError("a valid email address is required")
        if role not in ROLES:
            raise ValueError("a valid role is required")
        if status not in USER_STATUS:
            raise ValueError("invalid status")
        raw_domains = request.form.get("domains", "").strip()
        if not raw_domains:
            raise ValueError("Select at least one domain or explicitly choose All Domains")
        domain = _clean_domains(raw_domains)
        if domain != "all" and not set(domain.split(",")).issubset(set(all_domains())):
            raise ValueError("Invalid domain selection")
        if fetch_user_row(email):
            raise ValueError(f"{email} already exists — use Edit instead")
        now = now_str()
        q(f"INSERT INTO {APP_USERS_TABLE} (email, user_name, role, granted_by, granted_at, status, domain, updated_at) "
          f"VALUES ('{esc(email)}', '{esc(name)}', '{esc(role)}', '{esc(session.get('user') or 'admin')}', "
          f"'{now}', '{esc(status)}', '{esc(domain)}', '{now}')")
        return redirect(f"/users?added={quote(email)}")
    except Exception as exc:
        return redirect(f"/users?error={quote(str(exc)[:300])}")


@app.route("/users/edit", methods=["POST"])
def edit_user():
    require_rank(5)
    ensure_app_users_columns()
    orig = request.form.get("orig_email", "").strip().lower()
    name = request.form.get("user_name", "").strip()
    email = request.form.get("email", "").strip().lower()
    role = request.form.get("role", "")
    status = request.form.get("status", "active")
    try:
        old = fetch_user_row(orig)
        if not old:
            raise ValueError("user no longer exists")
        if not name:
            raise ValueError("user name is required")
        if not re.fullmatch(r"[a-z0-9._%+-]+@[a-z0-9.-]+", email):
            raise ValueError("a valid email address is required")
        if role not in ROLES:
            raise ValueError("a valid role is required")
        if status not in USER_STATUS:
            raise ValueError("invalid status")
        raw_domains = request.form.get("domains", "").strip()
        if not raw_domains:
            raise ValueError("Select at least one domain or explicitly choose All Domains")
        domain = _clean_domains(raw_domains)
        if domain != "all" and not set(domain.split(",")).issubset(set(all_domains())):
            raise ValueError("Invalid domain selection")
        if email != orig and fetch_user_row(email):
            raise ValueError(f"{email} already exists")
        if status == "inactive" and email == (session.get("user") or "").lower():
            raise ValueError("you cannot deactivate your own account")
        now = now_str()
        if email != orig:
            raise ValueError("Email identity is immutable; deactivate the old user and add the new identity")
        q(f"UPDATE {APP_USERS_TABLE} SET user_name = '{esc(name)}', role = '{esc(role)}', "
          f"status = '{esc(status)}', domain = '{esc(domain)}', updated_at = '{now}' "
          f"WHERE lower(email) = '{esc(orig)}'")
        _INACTIVE_CACHE["at"] = 0.0
        return redirect(f"/users?updated={quote(email)}")
    except Exception as exc:
        return redirect(f"/users?error={quote(str(exc)[:300])}")


@app.route("/users/status", methods=["POST"])
def set_user_status():
    require_rank(5)
    ensure_app_users_columns()
    email = request.form.get("email", "").strip().lower()
    status = request.form.get("status", "")
    try:
        if status not in USER_STATUS:
            raise ValueError("invalid status")
        if not fetch_user_row(email):
            raise ValueError("user not found")
        if status == "inactive" and email == (session.get("user") or "").lower():
            raise ValueError("you cannot deactivate your own account")
        now = now_str()
        q(f"UPDATE {APP_USERS_TABLE} SET status = '{esc(status)}', updated_at = '{now}' "
          f"WHERE lower(email) = '{esc(email)}'")
        _INACTIVE_CACHE["at"] = 0.0  # lockout check sees the change immediately
        return redirect(f"/users?status={quote(f'{email}: {status}')}")
    except Exception as exc:
        return redirect(f"/users?error={quote(str(exc)[:300])}")


@app.route("/")
def dashboard():
    # chip-based domain selection (session-persisted; the grant is the ceiling).
    # ?domains=__all__ resets to All Domains; ?domains= (empty) clears the
    # selection; ?domains=a,b toggles to exactly that set.
    granted_dom = (session.get("domain") or "all").strip()
    assigned = None if granted_dom.lower() == "all" else [d.strip() for d in granted_dom.split(",") if d.strip()]
    assigned_label = ", ".join(assigned) if assigned is not None else None
    pool = assigned if assigned is not None else all_domains()
    raw = request.args.get("domains")
    if raw is not None:
        if raw == "__all__":
            session["sel_domains"] = None
        else:
            poolset = set(pool)
            session["sel_domains"] = [p.strip() for p in raw.split(",") if p.strip() in poolset]
    sel = session.get("sel_domains")
    current = list(sel) if sel is not None else list(pool)
    curset = set(current)
    domain_items = []
    for d in pool:
        if d in curset:
            new, on = [x for x in current if x != d], True
        else:
            new, on = sorted(curset | {d}), False
        domain_items.append({"name": d, "on": on,
                             "href": "/?domains=" + quote(",".join(new))})
    all_on = sel is None

    all_monitors = [m for m in fetch_monitors()
                    if allowed_domain() is None or m["table_name"] in allowed_domain()]
    deployed = [m for m in all_monitors if m["status"] == "deployed"]
    results = latest_results()
    overall = compute_scores(deployed, results)
    tables = visible_tables({m["table_name"] for m in all_monitors})
    per_table = {t: compute_scores([m for m in deployed if m["table_name"] == t], results)
                 for t in tables}

    states = fetch_alert_states()
    alerts = []
    for m in deployed:
        r = results.get(m["monitor_id"])
        if not r or r["status"] not in ("fail", "warning"):
            continue
        if r["status"] == "warning":
            sev = "INFO"
        elif m["severity"] == "critical":
            sev = "CRITICAL"
        else:
            sev = "WARNING"
        st = states.get(m["monitor_id"]) or {}
        alerts.append({"monitor_id": m["monitor_id"], "table": m["table_name"],
                      "severity": sev, "observed": r["observed_value"],
                      "threshold": m["threshold"],
                      "observed_disp": fmt_observed(m["metric"], r["observed_value"]),
                      "threshold_disp": fmt_observed(m["metric"], m["threshold"]),
                      "state": st.get("state") or "Open",
                      "state_at": st.get("updated_at")})
    order = {"CRITICAL": 0, "WARNING": 1, "INFO": 2}
    state_order = {"Open": 0, "Acknowledged": 1, "Investigating": 1, "Resolved": 2}
    alerts.sort(key=lambda a: (order[a["severity"]], state_order.get(a["state"], 0)))

    cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
    checks_24h = int((q(f"SELECT COUNT(*) AS n FROM {cur_catalog()}.dqcc_results.monitor_results WHERE executed_at >= '{cutoff}'")
                     or [["0"]])[0][0] or 0)

    runs = run_history()
    week_cut = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
    week = [r["score"] for r in runs if r["executed_at"] >= week_cut and r["score"] is not None]
    week_avg = round(sum(week) / len(week), 1) if week else None

    fresh = {}
    for m in deployed:
        if m["metric"] == "freshness":
            r = results.get(m["monitor_id"])
            if r and r["observed_value"] is not None:
                d = int(r["observed_value"])
                cur = fresh.get(m["table_name"])
                fresh[m["table_name"]] = d if cur is None else min(cur, d)
    fresh_ok = all(v <= FRESHNESS_SLA_DAYS for v in fresh.values()) if fresh else None

    # per-table last-run timestamps for the tree (wireframe: "last run 4 min ago")
    last_run = {}
    for m in deployed:
        r = results.get(m["monitor_id"])
        if r and r.get("executed_at"):
            t = m["table_name"]
            if t not in last_run or str(r["executed_at"]) > str(last_run[t]):
                last_run[t] = r["executed_at"]
    last_ago = {t: ago_str(ts) for t, ts in last_run.items()}

    # 14-day trend chart: daily average of the overall score (wireframe: "last 14 days")
    by_day = {}
    for r in runs:
        if r["score"] is not None and r["executed_at"]:
            by_day.setdefault(str(r["executed_at"])[:10], []).append(r["score"])
    chart = [{"day": d, "score": round(sum(v) / len(v), 1)} for d, v in sorted(by_day.items())][-14:]

    return render_template("dashboard.html", overall=overall, tables=tables,
                           per_table=per_table, alerts=alerts, checks_24h=checks_24h,
                           week_avg=week_avg, trend=runs[-10:], fresh=fresh,
                           fresh_ok=fresh_ok, sla_days=FRESHNESS_SLA_DAYS,
                           latest_run_at=max((r["executed_at"] for r in results.values()), default=None),
                           last_ago=last_ago, chart=chart, alert_states=ALERT_STATES,
                           domain_items=domain_items, all_on=all_on,
                           all_href="/?domains=__all__", assigned_label=assigned_label,
                           sel=sel)


@app.route("/run-all", methods=["POST"])
def run_all():
    require_rank(3)  # DQCC_05 / URS matrix: Data Ops+ runs checks (steward cannot)
    run_id, n = run_checks()
    return redirect(f"/?ran={run_id}")


@app.route("/alert-state/<monitor_id>", methods=["POST"])
def set_alert_state(monitor_id):
    """Manual alert triage (Open/Acknowledged/Investigating/Resolved) — Data Ops+ (URS matrix)."""
    require_rank(3)
    state = request.form.get("state", "Open")
    if state not in ALERT_STATES:
        state = "Open"
    m = next((x for x in fetch_monitors() if x["monitor_id"] == monitor_id), None)
    if not m:
        abort(404)
    require_table_visible(m["table_name"])  # steward domain scoping still applies
    ensure_alert_states()
    now = now_str()
    q(f"DELETE FROM {alert_states_table()} WHERE monitor_id = '{esc(monitor_id)}'")
    q(f"INSERT INTO {alert_states_table()} (monitor_id, state, updated_by, updated_at) "
      f"VALUES ('{esc(monitor_id)}', '{esc(state)}', '{esc(session.get('user') or '')}', '{now}')")
    return redirect(f"/?state={quote(f'{monitor_id}: {state}')}")


@app.route("/table/<table>")
def table_page(table):
    ident(table)
    require_table_visible(table)  # URS matrix: steward sees own domain only
    monitors = fetch_monitors(table=table)
    for m in monitors:
        try:
            m["sql"] = build_sql(m)
        except Exception as exc:
            m["sql"] = f"-- cannot build: {exc}"
        if m["status"] == "pending":
            m["config_json"] = json.dumps(
                {k: m.get(k) for k in ("monitor_id", "table_name", "metric", "column_name",
                                      "threshold", "weight", "severity", "params")}, indent=2)
    results = latest_results()
    columns = [r[0] for r in q(f"SELECT column_name FROM `{cur_catalog()}`.information_schema.columns "
                               f"WHERE table_schema = '{SCHEMA}' AND table_name = '{esc(table)}' "
                               f"ORDER BY ordinal_position")]
    deployed = [m for m in monitors if m["status"] == "deployed"]
    stats = compute_scores(deployed, results)
    return render_template("table.html", table=table, monitors=monitors,
                           pending=[m for m in monitors if m["status"] == "pending"],
                           pending_edits=[m for m in monitors if m["status"] == "deployed"
                                           and m.get("pending_threshold") is not None],
                           results=results, columns=columns, settings=fetch_settings(),
                           stats=stats, metrics=METRICS, severities=SEVERITIES,
                           schedules=SCHEDULES)


@app.route("/table/<table>/run", methods=["POST"])
def run_table(table):
    require_rank(3)  # DQCC_05 / URS matrix: Data Ops+ runs checks
    ident(table)
    run_id, _n = run_checks(tables=[table])
    return redirect(f"/table/{table}?ran={run_id}")


@app.route("/table/<table>/schedule", methods=["POST"])
def set_schedule(table):
    require_rank(3)  # DQCC_05 / URS matrix: Data Ops+ manages schedules
    ident(table)
    schedule = request.form.get("schedule", "on-demand")
    if schedule not in SCHEDULES:
        schedule = "on-demand"
    now = now_str()
    q(f"MERGE INTO {SETTINGS_TABLE} t "
      f"USING (SELECT '{esc(table)}' AS table_name, '{esc(schedule)}' AS schedule, '{now}' AS updated_at) s "
      f"ON t.table_name = s.table_name "
      f"WHEN MATCHED THEN UPDATE SET schedule = s.schedule, updated_at = s.updated_at "
      f"WHEN NOT MATCHED THEN INSERT (table_name, schedule, updated_at) VALUES (s.table_name, s.schedule, s.updated_at)")
    return redirect(f"/table/{table}?schedule={schedule}")


@app.route("/table/<table>/add-monitor", methods=["POST"])
def add_monitor(table):
    require_author()  # URS matrix: Data Ops must not add monitors
    ident(table)
    require_table_visible(table)
    try:
        metric = request.form.get("metric", "")
        if metric not in METRICS:
            raise ValueError("unknown metric")
        column = request.form.get("column", "").strip()
        if metric in ("schema_check", "row_count", "row_count_deviation"):
            column = ""
        elif not column:
            raise ValueError("this metric needs a column")
        params = {}
        if metric == "format_validity":
            params["regex"] = request.form.get("regex", "").strip()
            if not params["regex"]:
                raise ValueError("regex required")
        elif metric == "range_validity":
            for k in ("min", "max"):
                v = request.form.get(k, "").strip()
                if v:
                    params[k] = float(v)
        elif metric == "domain_validity":
            params["allowed_values"] = request.form.get("allowed_values", "").strip()
            if not params["allowed_values"]:
                raise ValueError("allowed values required")
        elif metric == "consistency":
            params["value_col"] = ident(request.form.get("value_col", "").strip())
            params["factor_cols"] = [ident(x.strip()) for x in request.form.get("factor_cols", "").split(",") if x.strip()]
            if not params["factor_cols"]:
                raise ValueError("factor columns required")
            tol = request.form.get("tolerance", "").strip()
            params["tolerance"] = float(tol) if tol else 0.0
        elif metric == "referential_integrity":
            params["ref_table"] = ident(request.form.get("ref_table", "").strip())
            params["ref_column"] = ident(request.form.get("ref_column", "").strip())
            if not params["ref_table"] or not params["ref_column"]:
                raise ValueError("reference table and column required")
        elif metric == "row_count":
            for k in ("min_rows", "max_rows"):
                v = request.form.get(k, "").strip()
                if v:
                    params[k] = int(float(v))
        elif metric == "freshness_delay":
            params["ingestion_column"] = ident(request.form.get("ingestion_column", "").strip() or "ingestion_timestamp")
        elif metric == "row_count_deviation":
            ev = request.form.get("expected_rows", "").strip()
            if not ev:
                raise ValueError("expected rows required")
            params["expected_rows"] = int(float(ev))
        elif metric == "schema_check":
            # snapshot the current schema as the expectation; drift shows on later runs
            rows = q(f"SELECT column_name, LOWER(data_type) FROM `{cur_catalog()}`.information_schema.columns "
                     f"WHERE table_schema = '{SCHEMA}' AND table_name = '{esc(table)}' ORDER BY ordinal_position")
            params["expected"] = [[r[0], (r[1] or "").split("(")[0]] for r in rows]
        threshold = float(request.form.get("threshold", "0") or 0)
        custom = request.form.get("custom_weight", "").strip()
        weight = int(float(custom)) if custom else int(float(request.form.get("weight", "10")))
        if not 1 <= weight <= 50:
            raise ValueError("weight must be within 1-50 (D2 proposed)")
        severity = request.form.get("severity", "high")
        if severity not in SEVERITIES:
            raise ValueError("bad severity")
        monitor_id = f"{table[:2]}-{metric}-{uuid.uuid4().hex[:4]}"
        now = now_str()
        cols = ", ".join(MONITOR_COLS)
        vals = (f"'{esc(monitor_id)}', '{esc(table)}', '{esc(metric)}', '{esc(column)}', "
               f"{sqlval(threshold)}, {weight}, '{esc(severity)}', '{esc(json.dumps(params))}', "
               f"'pending', '{now}', '{now}'")
        q(f"INSERT INTO {cur_catalog()}.dqcc_config.monitors ({cols}) VALUES ({vals})")
        return redirect(f"/table/{table}?added={monitor_id}")
    except Exception as exc:
        return redirect(f"/table/{table}?error={quote(str(exc)[:300])}")


@app.route("/table/<table>/deploy/<monitor_id>", methods=["POST"])
def deploy_monitor(table, monitor_id):
    require_rank(4)  # FR-16 gate: Data Engineer+ only
    ident(table)
    q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET status = 'deployed', updated_at = '{now_str()}' "
      f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'pending'")
    return redirect(f"/table/{table}?deployed={monitor_id}")


@app.route("/table/<table>/cancel/<monitor_id>", methods=["POST"])
def cancel_monitor(table, monitor_id):
    require_rank(4)  # FR-16 gate: Data Engineer+ only
    ident(table)
    q(f"DELETE FROM {cur_catalog()}.dqcc_config.monitors WHERE monitor_id = '{esc(monitor_id)}' AND status = 'pending'")
    return redirect(f"/table/{table}?cancelled={monitor_id}")


@app.route("/table/<table>/remove/<monitor_id>", methods=["POST"])
def remove_monitor(table, monitor_id):
    require_rank(4)  # URS matrix: only the Data Engineer removes monitors
    ident(table)
    # audit-friendly: flag as removed (kept, never executed) instead of deleting
    q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET status = 'removed', updated_at = '{now_str()}' "
      f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'deployed'")
    return redirect(f"/table/{table}?removed={monitor_id}")


@app.route("/table/<table>/edit-monitor/<monitor_id>", methods=["POST"])
def edit_monitor(table, monitor_id):
    """Save threshold/weight/severity changes as a PENDING configuration.
    The deployed monitor keeps running with its active values until an
    engineer deploys the proposal (original config stays active)."""
    require_author()  # URS matrix: Data Ops cannot propose monitor edits
    ident(table)
    require_table_visible(table)
    try:
        gate = role_rank(session.get("role")) >= 4  # steward may change WEIGHT only
        ms = [m for m in fetch_monitors(table=table)
              if m["monitor_id"] == monitor_id and m["status"] == "deployed"]
        if not ms:
            raise ValueError("monitor not found or not deployed")
        m = ms[0]
        weight = int(float(request.form.get("weight", "") or m["weight"]))
        if not 1 <= weight <= 50:
            raise ValueError("weight must be within 1-50 (D2 proposed)")
        if gate:
            threshold = float(request.form.get("threshold", "") or m["threshold"])
            if threshold < 0:
                raise ValueError("threshold must be >= 0")
            severity = request.form.get("severity") or m["severity"]
            if severity not in SEVERITIES:
                raise ValueError("bad severity")
        else:  # steward proposals are weight-only (URS matrix)
            threshold, severity = m["threshold"], m["severity"]
        if (threshold, weight, severity) == (m["threshold"], m["weight"], m["severity"]):
            raise ValueError("no changes to save")
        now = now_str()
        actor = session.get("user") or "unknown"
        q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET "
          f"pending_threshold = {sqlval(threshold)}, pending_weight = {weight}, "
          f"pending_severity = '{esc(severity)}', proposed_by = '{esc(actor)}', proposed_at = '{now}' "
          f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'deployed'")
        _log_monitor_edit(m, "proposed", threshold, weight, severity, actor, now)
        return redirect(f"/table/{table}?edit-saved={monitor_id}")
    except Exception as exc:
        return redirect(f"/table/{table}?error={quote(str(exc)[:300])}")


@app.route("/table/<table>/deploy-edit/<monitor_id>", methods=["POST"])
def deploy_edit(table, monitor_id):
    """Apply the pending configuration — the existing deployment confirmation
    is the human approval gate. The DQ score recomputes only when quality
    checks next run (results carry execution-time weights)."""
    require_rank(4)  # FR-16 gate: Data Engineer+ only
    ident(table)
    require_table_visible(table)
    try:
        ms = [m for m in fetch_monitors(table=table)
              if m["monitor_id"] == monitor_id and m["status"] == "deployed"
              and m["pending_threshold"] is not None]
        if not ms:
            raise ValueError("no pending edit for this monitor")
        m = ms[0]
        now = now_str()
        actor = session.get("user") or "unknown"
        q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET "
          f"threshold = pending_threshold, weight = pending_weight, severity = pending_severity, "
          f"updated_at = '{now}', pending_threshold = NULL, pending_weight = NULL, "
          f"pending_severity = NULL, proposed_by = NULL, proposed_at = NULL "
          f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'deployed' AND pending_threshold IS NOT NULL")
        _log_monitor_edit(m, "deployed", m["pending_threshold"], m["pending_weight"],
                          m["pending_severity"], actor, now)
        return redirect(f"/table/{table}?edit-deployed={monitor_id}")
    except Exception as exc:
        return redirect(f"/table/{table}?error={quote(str(exc)[:300])}")


@app.route("/table/<table>/discard-edit/<monitor_id>", methods=["POST"])
def discard_edit(table, monitor_id):
    """Discard the pending configuration; the active values are untouched."""
    require_author()
    ident(table)
    require_table_visible(table)
    try:
        ms = [m for m in fetch_monitors(table=table)
              if m["monitor_id"] == monitor_id and m["status"] == "deployed"
              and m["pending_threshold"] is not None]
        if not ms:
            raise ValueError("no pending edit for this monitor")
        m = ms[0]
        now = now_str()
        actor = session.get("user") or "unknown"
        q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET pending_threshold = NULL, pending_weight = NULL, "
          f"pending_severity = NULL, proposed_by = NULL, proposed_at = NULL "
          f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'deployed' AND pending_threshold IS NOT NULL")
        _log_monitor_edit(m, "discarded", m["pending_threshold"], m["pending_weight"],
                          m["pending_severity"], actor, now)
        return redirect(f"/table/{table}?edit-discarded={monitor_id}")
    except Exception as exc:
        return redirect(f"/table/{table}?error={quote(str(exc)[:300])}")


def _diag_bullets(s):
    out = []
    for line in re.split(r"\n+", s or ""):
        line = line.strip().lstrip("-").strip()
        if line:
            out.append(line)
    return out


def parse_diagnosis(text):
    """Split the model reply into PLAIN/WHY/NEXT/TECH sections; {} if not structured."""
    d = {}
    for key in ("PLAIN", "WHY", "NEXT", "TECH"):
        m = re.search(rf"(?ims)^\s*{key}\s*:\s*(.*?)(?=^\s*(?:PLAIN|WHY|NEXT|TECH)\s*:|\Z)", text or "")
        if m and m.group(1).strip():
            val = m.group(1).strip()
            d[key] = _diag_bullets(val) if key in ("WHY", "NEXT") else val
    return d


@app.route("/table/<table>/diagnose/<monitor_id>")
def diagnose(table, monitor_id):
    require_rank(1)  # URS matrix: auto-diagnose is open to every role
    ident(table)
    require_table_visible(table)  # steward domain scoping still applies
    m = next((x for x in fetch_monitors() if x["monitor_id"] == monitor_id), None)
    r = latest_results().get(monitor_id)
    if not m or not r:
        return redirect(f"/table/{table}?error=No+recorded+result+yet+for+{monitor_id}")
    metric_desc = METRICS.get(m["metric"], "")
    prompt = (
        f"Data quality check '{m['monitor_id']}' on table {CATALOG}.{SCHEMA}.{m['table_name']} "
        f"(metric: {m['metric']} - {metric_desc}, column: {m.get('column_name') or 'table-level'}, "
        f"threshold: {m['threshold']}, severity: {m['severity']}) observed value "
        f"{r['observed_value']} with status {r['status']}. Evidence: {r['evidence']}. "
        "You are a data quality advisor. Respond in EXACTLY this format with these four section "
        "labels and no other headings (total under 250 words):\n"
        "PLAIN: two or three sentences in plain, non-technical language explaining what this check "
        "measures and what went wrong, written for a business user who has never used SQL.\n"
        "WHY: 2-3 likely root causes, each on its own line starting with '- ', in plain language.\n"
        "NEXT: 2-3 concrete next steps, each on its own line starting with '- ', saying what the "
        "data team should check or do (avoid jargon where possible).\n"
        "TECH: brief technical notes for data engineers, ending with one SQL query to investigate."
    )
    try:
        rows = q(f"SELECT ai_query('{AI_MODEL}', '{esc(prompt)}') AS diagnosis")
        text = (rows[0][0] if rows and rows[0] else "Model returned no output.")
    except Exception as exc:
        text = f"AI diagnosis unavailable: {exc}"
    return render_template("diagnose.html", table=table, m=m, r=r,
                           diagnosis=text, d=parse_diagnosis(text),
                           model=AI_MODEL, metric_desc=metric_desc)


if __name__ == "__main__":
    port = int(os.environ.get("DATABRICKS_APP_PORT") or os.environ.get("FLASK_RUN_PORT") or 8000)
    app.run(host="0.0.0.0", port=port, debug=False)
