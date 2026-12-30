# DQCC — Data Quality Control Center (POC, Databricks Free Edition)
# No-code data quality monitoring over Unity Catalog.
# Wireframe: "dqcc_dashboard wireframe sample" (3-table POC scope).
# Metric semantics mirror the validated DQCC_04_Rule_Execution_Engine
# notebook (TC-05/TC-06/TC-07 PASS on 2026-12-02).

import contextvars
import json
import os
import re
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

try:
    from zoneinfo import ZoneInfo  # tz-aware schedule computation (Step 7)
except ImportError:  # tz database unavailable — reported as unavailable, never assumed
    ZoneInfo = None

from flask import Flask, redirect, render_template, request, session, abort, jsonify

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

# Data Quality Diagnosis contract (advisory; kept separate from monitor status)
DIAG_CLASSIFICATIONS = ("DATA_QUALITY_ISSUE", "NORMAL_DATA_BEHAVIOUR",
                        "INCORRECT_MONITOR_CONFIGURATION", "REQUIRES_REVIEW")
DIAG_DEDUP_ASSESSMENTS = ("REQUIRED", "NOT_REQUIRED", "REQUIRES_VERIFICATION", "NOT_APPLICABLE")
# Plain-English display labels for the full-screen diagnosis view (display
# only — the underlying values, validation and safety logic are unchanged).
STATUS_LABELS = {"pass": "Passed", "warning": "Warning", "fail": "Failed", "execution_error": "Execution error"}
CLASS_LABELS = {"DATA_QUALITY_ISSUE": "Data quality issue", "NORMAL_DATA_BEHAVIOUR": "Normal data behaviour",
                "INCORRECT_MONITOR_CONFIGURATION": "Incorrect monitor configuration", "REQUIRES_REVIEW": "Requires review"}
VERDICT_LABELS = {"REQUIRED": "Required", "NOT_REQUIRED": "Not required", "REQUIRES_VERIFICATION": "Verification required",
                  "NOT_APPLICABLE": "Not applicable"}
DEDUP_METRICS = ("duplicate_count", "uniqueness", "duplicate_percent")

# Role catalogue (DQCC_05 sections 1, 2 and 6) — aligned with the URS
# roles matrix (Viewer / Data Steward / Data Ops / Data Engineer, plus a
# Platform Admin for grants). Rank orders authority. With native Databricks
# Apps authentication every role requires an active grant in app_users:
# /login resolves the forwarded workspace identity's grant and redirects
# straight to the Dashboard; unregistered identities get the blocked page
# (no auto-grant). NOTE: capability checks are NOT purely rank-based —
# proposing monitors and editing weights belong to the AUTHOR roles
# (steward/engineer/admin) while Data Ops outranks the steward but must not
# author monitors (URS matrix).
ROLES = {
    "Viewer": {
        "rank": 1, "self_select": True,
        "summary": "Read-only: dashboard scores, alerts, run history, generated SQL — plus Data Quality Diagnosis on failures.",
        "purpose": "Read-only visibility of data quality for authorized domains, with advisory AI diagnosis of failures.",
        "allowed": ["View authorized dashboards, DQ scores and trends",
                    "View active alerts, monitor results, evidence and generated SQL",
                    "View run history", "Trigger advisory Data Quality Diagnosis"],
        "restricted": ["Run checks", "Manage schedules", "Add, edit, deploy or remove monitors",
                       "Assign or manage issues", "Manage users and grants"],
        "scope": "Authorized domains (an unrestricted grant sees all)",
        "approval": "Granted by a Platform Admin — required before first sign-in",
    },
    "Data Steward": {
        "rank": 2, "self_select": True,
        "summary": "Domain persona: proposes monitors (pending only) and may adjust monitor weights — sees own domain only.",
        "purpose": "Business-domain owner: registers permitted tables, proposes monitors and tunes weights within assigned domains.",
        "allowed": ["See assigned domains only",
                    "Select and register permitted tables",
                    "Propose column-level monitors (saved pending, never scores)",
                    "Adjust monitor weights",
                    "Assign issues within the authorized domain",
                    "Trigger Data Quality Diagnosis"],
        "restricted": ["Change deployed thresholds", "Run checks", "Manage schedules",
                       "Deploy or remove monitors", "Manage users and grants"],
        "scope": "Assigned domains only (grant-scoped)",
        "approval": "Granted by a Platform Admin — visibility limited to granted domains",
    },
    "Data Ops": {
        "rank": 3, "self_select": False,
        "summary": "Operational persona: runs checks on demand and manages schedules — cannot author or modify monitors.",
        "purpose": "Operational responder: runs configured checks and manages schedules, never authors monitors.",
        "allowed": ["Run individual and all configured checks",
                    "Manage supported schedules",
                    "View authorized monitoring results and active alerts",
                    "Assign and manage operational issues",
                    "Trigger Data Quality Diagnosis"],
        "restricted": ["Add, edit, deploy or remove monitors",
                       "Change thresholds, weights or severities", "Manage users and grants"],
        "scope": "All domains (or grant-scoped)",
        "approval": "Explicit Platform Admin grant required",
    },
    "Data Engineer": {
        "rank": 4, "self_select": False,
        "summary": "Gate authority: deploys, cancels, removes monitors; owns weights, thresholds, severities and the catalogue.",
        "purpose": "Gate authority: authors, approves and maintains monitors, thresholds and the scoring scheme.",
        "allowed": ["Discover and register authorized workspace tables",
                    "Add and configure monitors",
                    "Manage weights, thresholds and severities",
                    "Approve, deploy, cancel and remove monitors",
                    "Run checks and manage supported schedules",
                    "Manage the metric catalogue and scoring configuration",
                    "Assign and manage authorized issues",
                    "Trigger Data Quality Diagnosis"],
        "restricted": ["Manage application users, roles and grants"],
        "scope": "All workspace tables",
        "approval": "Explicit Platform Admin grant required",
    },
    "Platform Admin": {
        "rank": 5, "self_select": False,
        "summary": "Workspace administrator: full authority plus in-app user access management. No password — identity is the workspace login.",
        "purpose": "Workspace administrator: full application authority plus user, role and domain-grant management.",
        "allowed": ["Everything the Data Engineer application role can do",
                    "Manage users, roles and domain access",
                    "Grant and revoke application access",
                    "Activate and deactivate users",
                    "Assign any application-level issue"],
        "restricted": ["External workspace administration — requires separate Databricks privileges"],
        "scope": "All domains",
        "approval": "Explicit Platform Admin grant required",
    },
}

AUTHOR_ROLES = ("Data Steward", "Data Engineer", "Platform Admin")  # may propose/weight-edit (not Data Ops)

# ---------------- role permission matrix (Add User selector) ----------------
# Display-only comparison grid for the Add User form. Every row is derived
# from the live RBAC guards above — rank thresholds mirror the require_rank()
# calls on the routes, author membership mirrors AUTHOR_ROLES — so the matrix
# can never advertise a permission the backend does not enforce. The
# enforcement itself is unchanged.
PERMISSION_ROWS = (
    ("View Dashboard", 1),             # dashboard GET: any signed-in role
    ("View Data Quality Scores", 1),   # scores render on the same page
    ("View Issues", 1),                # alerts / issues lists: read-only
    ("Configure Monitors", "author"),  # require_author(): register + propose
    ("Edit Monitors", "author"),      # require_author(): pending monitor edits
    ("Run Quality Checks", 3),        # /run-all, per-table run, schedules
    ("Deploy Monitors", 4),          # deploy / cancel / remove / deploy-edit
    ("AI Diagnosis", 1),              # diagnose route: every role
    ("Assign Issues", 2),            # issue state posts, can_assign
    ("Manage Users", 5),             # /users* routes
)


def role_matrix():
    """Rows for the Add User role matrix: (permission label, {role: allowed})
    computed from ROLES ranks and AUTHOR_ROLES — nothing hand-authored."""
    rows = []
    for label, rule in PERMISSION_ROWS:
        cells = {}
        for name, spec in ROLES.items():
            cells[name] = (name in AUTHOR_ROLES if rule == "author"
                           else spec["rank"] >= rule)
        rows.append((label, cells))
    return rows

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

# Friendly, business-facing wording for each check (UI redesign, display-only):
# (short label, the question it answers, unit for thresholds/observations).
# The engine, stored values, scoring and validation semantics are unchanged.
METRIC_LABELS = {
    "null_percent": ("Missing values", "What share of the column is empty (missing)?", "%"),
    "duplicate_count": ("Duplicate key values", "How many key values appear more than once?", ""),
    "uniqueness": ("Duplicate key values", "How many key values appear more than once?", ""),
    "format_validity": ("Format violations", "How many values do not match the expected format?", ""),
    "range_validity": ("Out-of-range values", "How many values fall outside the allowed range?", ""),
    "domain_validity": ("Unexpected categories", "How many values are not on the allowed list?", ""),
    "consistency": ("Inconsistent totals", "How many rows do not add up (total vs its parts)?", ""),
    "referential_integrity": ("Broken references", "How many keys are missing in the parent table?", ""),
    "freshness": ("Data freshness", "How many days old is the newest record?", " days"),
    "schema_check": ("Schema changes", "How many columns are missing or changed type?", ""),
    "row_count": ("Row volume", "Is the row count within the expected range?", ""),
    "null_count": ("Missing values", "How many rows have no value in this column?", ""),
    "blank_count": ("Blank values", "How many values are empty or whitespace-only?", ""),
    "duplicate_percent": ("Duplicate key values", "What share of rows has a repeated key?", "%"),
    "distinct_count": ("Distinct values", "How many distinct values does the column hold?", ""),
    "negative_count": ("Negative numbers", "How many numeric values are below zero?", ""),
    "last_updated_time": ("Last update", "How many hours ago was the column last updated?", " h"),
    "freshness_delay": ("Ingestion delay", "How many hours behind ingestion is the business event?", " h"),
    "row_count_deviation": ("Volume deviation", "How far does the row count deviate from what is expected?", "%"),
}

# Checks that run against the whole table rather than one column.
TABLE_LEVEL_METRICS = ("schema_check", "row_count", "row_count_deviation")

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
    out = (r.get("result") or {}).get("data_array") or []
    _maybe_invalidate(sql)
    return out


# Write detection for cache invalidation: any successful DDL/DML statement
# drops the metadata caches (see _meta_cache_invalidate) so the next request
# reads fresh configuration.
_WRITE_PREFIXES = ("ALTER ", "INSERT ", "MERGE ", "UPDATE ", "DELETE ",
                   "CREATE ", "DROP ", "TRUNCATE ")


def _maybe_invalidate(sql):
    head = str(sql or "").lstrip().upper()
    if head.startswith(_WRITE_PREFIXES):
        _meta_cache_invalidate()


def _ident_or_404(name):
    """Path-parameter identifier: invalid names get a clean 404, never a 500."""
    try:
        return ident(name)
    except ValueError:
        abort(404)


def esc(value):
    """Escape a SQL string literal (DBSQL: quotes doubled)."""
    return str(value).replace("'", "''")


def ident(name):
    """Validate an identifier coming from config or forms (injection guard)."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(name or "")):
        raise ValueError(f"invalid identifier: {name!r}")
    return str(name)


def now_str():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def cur_catalog():
    """Active DQCC catalog chosen at login; falls back to the app default (DQCC_CATALOG).
    Outside a request context (async Run All thread) the session is unavailable,
    so the catalog captured at run start is used instead — see _RUN_CATALOG."""
    try:
        cat = session.get("catalog")
    except RuntimeError:  # background thread: no request context
        cat = _RUN_CATALOG.get()
    if cat and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(cat)):
        return str(cat)
    return CATALOG


# Catalog for the async Run All thread: the session is request-scoped and
# cannot be read from the thread, so run_all captures the caller's catalog
# here (contextvar) before spawning; _execute_run_all sets it. Falls back to
# the CATALOG default when absent.
_RUN_CATALOG = contextvars.ContextVar("dqcc_run_catalog", default=None)


_DQCC_CATALOGS_CACHE = {"at": 0.0, "cats": None}


# ---------------- metadata caches (response-time optimization) ----------------
# Frequently re-read configuration (registered tables, schedules, monitors,
# active users) is cached per catalog for 30s. Every successful write through
# q() drops all of them (see _maybe_invalidate), so in-app edits are visible
# on the next request; the TTL only bounds out-of-app changes such as the
# scheduled Lakeflow cycle. User access isolation is unchanged — role and
# domain filtering is applied by the callers after the shared cache read,
# per request.

_META_TTL = 30.0
_REG_TABLES_CACHE = {"at": 0.0, "rows": None, "cat": None}
_SETTINGS_CACHE = {"at": 0.0, "rows": None, "cat": None}
_MONITORS_CACHE = {"at": 0.0, "rows": None, "cat": None}
_ACTIVE_USERS_CACHE = {"at": 0.0, "rows": None, "cat": None}
# Result-side caches (Phase 4 cold-load performance): raw result rows cached
# 30s per catalog. Every write through q() drops them (see _maybe_invalidate),
# and these tables are only written in-app (Run All, monitor edits, issue
# state changes) — the scheduled Lakeflow cycle writes scheduled_monitor_results,
# which none of these queries read, so no stale data can be shown. Dicts are
# rebuilt from the cached raw rows on every call, so callers can never mutate
# the cache, and user/domain filtering stays per-request, after the shared
# read — access isolation is unchanged.
_LATEST_RESULTS_CACHE = {"at": 0.0, "rows": None, "cat": None}
_RUN_HISTORY_CACHE = {"at": 0.0, "rows": None, "cat": None}
_ISSUES_CACHE = {"at": 0.0, "rows": None, "cat": None}


def _meta_cache_invalidate():
    """Drop every metadata cache (called after any successful write)."""
    for c in (_REG_TABLES_CACHE, _SETTINGS_CACHE, _MONITORS_CACHE, _ACTIVE_USERS_CACHE,
              _LATEST_RESULTS_CACHE, _RUN_HISTORY_CACHE, _ISSUES_CACHE):
        c.update({"at": 0.0, "rows": None, "cat": None})
    try:
        _REG_LOC_CACHE.update({"at": 0.0, "map": None})
        _ALL_DOMAINS_CACHE.update({"at": 0.0, "v": None})
        _GRANT_CACHE.update({"rows": {}})
        _USER_ROW_CACHE.update({"rows": {}})
    except NameError:  # module still initialising
        pass


def _active_users():
    """Active app_users rows (email, user_name, role, domain), cached 30s per
    catalog (app_users writes invalidate). Domain eligibility is decided by
    the caller per request, never by this shared cache."""
    cat = cur_catalog()
    now = time.time()
    if _ACTIVE_USERS_CACHE["rows"] is None or _ACTIVE_USERS_CACHE["cat"] != cat \
            or now - _ACTIVE_USERS_CACHE["at"] > _META_TTL:
        _ACTIVE_USERS_CACHE.update({
            "at": now, "cat": cat,
            "rows": q(f"SELECT email, COALESCE(user_name, ''), role, COALESCE(domain, 'all') "
                      f"FROM {APP_USERS_TABLE} WHERE status = 'active' ORDER BY email")})
    return _ACTIVE_USERS_CACHE["rows"]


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
    """Fully qualified target of a monitored table: its REGISTERED location
    (table_settings) — never a hardcoded schema. Falls back to the DQCC
    default only for deployments that predate registration."""
    cat, sch = registered_location(table)
    return f"`{cat}`.`{sch}`.`{_ident_or_404(table)}`"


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


def _table_columns(cat, *tables):
    """Column names of one or more dqcc_config tables in a SINGLE
    information_schema read — replaces the former one-query-per-column probes
    in the ensure_* migrations, where every probe cost a full statement round
    trip on every cold page load. Returns {table: set(column_names)}, or None
    when the read fails so callers can fall back to the original probes."""
    try:
        names = ", ".join(f"'{t}'" for t in tables)
        out = {t: set() for t in tables}
        for t, col in q(f"SELECT table_name, column_name FROM `{cat}`.information_schema.columns "
                        f"WHERE table_schema = 'dqcc_config' AND table_name IN ({names})"):
            out[t].add(str(col))
        return out
    except Exception:
        return None


def monitor_edit_history_table():
    return f"{cur_catalog()}.dqcc_config.monitor_edit_history"


def ensure_monitor_edit_support():
    """Pending-edit columns on monitors + edit-history audit table.
    Idempotent (ADD COLUMN / CREATE IF NOT EXISTS); never deletes or rewrites
    existing monitor records."""
    cat = cur_catalog()
    if cat in _MONITOR_EDIT_ENSURED:
        return
    # Databricks SQL rejects ADD COLUMN IF NOT EXISTS (PARSE_SYNTAX_ERROR);
    # check information_schema and add only missing columns (idempotent).
    # One batched information_schema read covers the five pending-edit columns
    # AND the audit table's existence: a current deployment pays a single
    # statement here instead of six (five per-column probes + CREATE).
    cols = _table_columns(cat, "monitors", "monitor_edit_history")
    pending_cols = (("pending_threshold", "DOUBLE"), ("pending_weight", "INT"),
                    ("pending_severity", "STRING"), ("proposed_by", "STRING"),
                    ("proposed_at", "STRING"))
    if cols is None:
        for col, typ in pending_cols:
            have = q(f"SELECT 1 FROM `{cat}`.information_schema.columns "
                     f"WHERE table_schema = 'dqcc_config' AND table_name = 'monitors' "
                     f"AND column_name = '{col}' LIMIT 1")
            if not have:
                q(f"ALTER TABLE {cat}.dqcc_config.monitors ADD COLUMN {col} {typ}")
    else:
        for col, typ in pending_cols:
            if col not in cols["monitors"]:
                q(f"ALTER TABLE {cat}.dqcc_config.monitors ADD COLUMN {col} {typ}")
    if cols is None or not cols["monitor_edit_history"]:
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
    """Monitors with pending-edit columns. The full monitor list is cached 30s
    per catalog (writes invalidate); status/table/removed filtering happens
    in Python so every caller shares one cached read. Returns fresh dicts, so
    callers can never mutate the cache."""
    ensure_monitor_edit_support()  # pending-edit columns must exist for the SELECT
    cat = cur_catalog()
    now = time.time()
    if _MONITORS_CACHE["rows"] is None or _MONITORS_CACHE["cat"] != cat \
            or now - _MONITORS_CACHE["at"] > _META_TTL:
        cols = MONITOR_COLS + PENDING_EDIT_COLS
        allrows = []
        for row in q(f"SELECT {', '.join(cols)} FROM {cat}.dqcc_config.monitors "
                     f"ORDER BY table_name, monitor_id"):
            d = dict(zip(cols, row))
            try:
                d["params"] = json.loads(d.get("params") or "{}")
            except ValueError:
                d["params"] = {}
            d["threshold"] = float(d["threshold"]) if d["threshold"] is not None else 0.0
            d["weight"] = int(d["weight"]) if d["weight"] is not None else 0
            d["pending_threshold"] = float(d["pending_threshold"]) if d["pending_threshold"] is not None else None
            d["pending_weight"] = int(d["pending_weight"]) if d["pending_weight"] is not None else None
            allrows.append(d)
        _MONITORS_CACHE.update({"at": now, "cat": cat, "rows": allrows})
    out = []
    for d in _MONITORS_CACHE["rows"]:
        if status:
            if d["status"] != status:
                continue
        elif not include_removed and d["status"] == "removed":
            continue
        if table and d["table_name"] != table:
            continue
        out.append(dict(d))
    return out


def fetch_settings():
    """table_name -> schedule, cached 30s per catalog (writes invalidate)."""
    cat = cur_catalog()
    now = time.time()
    if _SETTINGS_CACHE["rows"] is None or _SETTINGS_CACHE["cat"] != cat \
            or now - _SETTINGS_CACHE["at"] > _META_TTL:
        _SETTINGS_CACHE.update({
            "at": now, "cat": cat,
            "rows": q(f"SELECT table_name, schedule FROM {cat}.dqcc_config.table_settings")})
    return {r[0]: r[1] for r in _SETTINGS_CACHE["rows"]}


# ---------------- scheduled execution visibility (Step 7) ----------------
# The scheduled cycle runs OUTSIDE the app: the Lakeflow Job
# SCHEDULED_JOB_NAME triggers the dqcc_sdp pipeline, which executes every
# DEPLOYED monitor on registered, enabled tables and writes
# dqcc_results.scheduled_monitor_results. The per-table schedule stored in
# table_settings is reference metadata — it does NOT gate the pipeline.
# Every displayed value comes from a real source (table_settings, the
# read-only Jobs API, scheduled_monitor_results); nothing is assumed or
# hardcoded, and missing data reports as unavailable.

SCHEDULED_JOB_NAME = "dqcc_daily_quality_cycle"
_SCHEDULED_JOB_CACHE = {"at": 0.0, "info": None}
_SCHEDULED_JOB_TTL = 300.0  # seconds — the Job schedule rarely changes
SCHEDULE_LABELS = {"on-demand": "On-Demand", "hourly": "Hourly", "4h": "Every 4 hours",
                   "12h": "Every 12 hours", "daily": "Daily"}


def _scheduled_job_info():
    """Actual schedule of the scheduled-cycle Job, read via the Jobs API
    (5-minute cache). Read-only: no Job is created, modified, paused or
    triggered here. Returns {'cron', 'tz', 'paused'} or None when the job
    or its schedule cannot be read."""
    if time.time() - _SCHEDULED_JOB_CACHE["at"] < _SCHEDULED_JOB_TTL:
        return _SCHEDULED_JOB_CACHE["info"]
    info = None
    try:
        r = w.api_client.do("GET", "/api/2.1/jobs/list",
                            query={"name": SCHEDULED_JOB_NAME, "limit": 1})
        jobs = (r or {}).get("jobs") or []
        sched = ((jobs[0].get("settings") or {}).get("schedule") or {}) if jobs else {}
        if sched.get("quartz_cron_expression") and sched.get("timezone_id"):
            info = {"cron": sched["quartz_cron_expression"],
                    "tz": sched["timezone_id"],
                    "paused": str(sched.get("pause_status") or "").upper() == "PAUSED"}
    except Exception:
        info = None  # unavailable — callers report it, never assume
    _SCHEDULED_JOB_CACHE.update({"at": time.time(), "info": info})
    return info


def _cron_time(cron):
    """(kind, hour, minute) actually configured in a quartz cron
    (fields: sec min hour dom mon dow). Supports the fixed-time daily and
    fixed-minute hourly shapes only; anything else returns None so the UI
    shows 'Schedule unavailable' instead of a guess."""
    f = [c.strip() for c in str(cron or "").split()]
    if len(f) != 6:
        return None
    sec, minute, hour, dom, mon, dow = f
    if sec not in ("0", "00") or dom not in ("*", "?") or mon != "*" or dow not in ("*", "?"):
        return None
    try:
        if "*" not in hour and "*" not in minute:
            h, m = int(hour), int(minute)
            if h < 24 and m < 60:
                return ("daily", h, m)
        if "*" in hour and "*" not in minute and int(minute) < 60:
            return ("hourly", None, int(minute))
    except ValueError:
        return None
    return None


def _fmt_clock(h, m):
    """06:00-style 12-hour clock time (e.g. 6, 0 -> '06:00 AM')."""
    return f"{h % 12 or 12:02d}:{m:02d} {'AM' if h < 12 else 'PM'}"


def _next_run(kind, hh, mm, tz_name):
    """Next scheduled occurrence computed in the Job's own time zone from
    its real cron — never a hardcoded time. None when not computable."""
    if ZoneInfo is None:
        return None
    try:
        now = datetime.now(ZoneInfo(tz_name))
        if kind == "hourly":
            nxt = now.replace(minute=mm, second=0, microsecond=0)
            if nxt <= now:
                nxt += timedelta(hours=1)
        else:
            nxt = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if nxt <= now:
                nxt += timedelta(days=1)
        return nxt
    except Exception:
        return None


def _cycle_fields(job):
    """Actual scheduled-cycle display fields from the Job's real cron, or
    None when the Job itself is unavailable. headline is absent when the
    cron shape is not supported (time fields then report unavailable)."""
    if not job:
        return None
    fields = {"summary": "Schedule unavailable", "time": "", "tz": "",
              "next_run": "", "status": "Paused" if job["paused"] else "Active"}
    ct = _cron_time(job["cron"])
    if not ct:
        return fields
    kind, hh, mm = ct
    abbr = ""
    if ZoneInfo is not None:
        try:
            abbr = datetime.now(ZoneInfo(job["tz"])).strftime("%Z")
        except Exception:
            abbr = ""
    zone = abbr or job["tz"]
    t = _fmt_clock(hh, mm) if kind == "daily" else f":{mm:02d} past each hour"
    headline = (f"Daily at {_fmt_clock(hh, mm)} {zone}" if kind == "daily"
                else f"Hourly at :{mm:02d} {zone}")
    nxt = _next_run(kind, hh, mm, job["tz"])
    next_disp = (f"{nxt.strftime('%a %d %b %Y')}, {_fmt_clock(nxt.hour, nxt.minute)} {zone}"
                 if nxt else "")
    fields.update({"summary": headline, "time": t,
                   "tz": f"{abbr} ({job['tz']})" if abbr else job["tz"],
                   "next_run": next_disp, "headline": headline})
    return fields


def schedule_info(table, has_deployed=False):
    """Scheduling display info for one table (Step 7). Sources: frequency
    from table_settings; execution time, time zone and Active/Paused status
    from the scheduled-cycle Job (read-only Jobs API, cached); last
    execution from scheduled_monitor_results. Never raises; missing data
    reports as unavailable rather than assumed."""
    stored = (fetch_settings().get(table) or "on-demand")
    out = {"frequency": SCHEDULE_LABELS.get(stored, stored or "On-Demand"),
           "manual": stored == "on-demand", "available": False, "summary": "",
           "time": "", "tz": "", "next_run": "", "status": "",
           "last_run": "", "cadence_note": ""}
    try:
        rows = q(f"SELECT MAX(executed_at) FROM {cur_catalog()}.dqcc_results.scheduled_monitor_results "
                 f"WHERE table_name = '{esc(table)}'")
        if rows and rows[0] and rows[0][0]:
            out["last_run"] = str(rows[0][0])
    except Exception:
        pass
    cyc = _cycle_fields(_scheduled_job_info())
    if out["manual"]:
        out["summary"] = "Manual execution only"
        if has_deployed:
            head = (cyc or {}).get("headline") or "schedule unavailable"
            out["cadence_note"] = ("deployed monitors still execute in the scheduled cycle — "
                                   + head.lower())
    elif cyc:
        out.update({k: cyc[k] for k in ("summary", "time", "tz", "next_run", "status")})
        out["available"] = bool(cyc.get("headline"))
        if cyc.get("headline") and stored in ("hourly", "4h", "12h"):
            out["cadence_note"] = ("stored schedule says " + SCHEDULE_LABELS[stored] +
                                   ", but the scheduled cycle actually runs "
                                   + cyc["headline"].lower() +
                                   " — the stored schedule is reference metadata")
    else:
        out["summary"] = "Schedule unavailable"
    return out


# ---------------- workspace discovery & table registration (PRD §6–§7) -----
# Lazy, on-demand metadata discovery (SHOW / information_schema — no table
# scans) plus EXPLICIT registration of selected tables into table_settings.
# Discovery is limited to author roles and bounded by the app principal's own
# Unity Catalog privileges; a bounded read probe verifies SELECT access before
# a table can be registered. No privileges are ever granted automatically.

_DISCOVERY_CATALOGS_CACHE = {"at": 0.0, "cats": None}


def discover_catalogs():
    """Catalogs the app principal can see (cached 5 min; system excluded)."""
    now = time.time()
    if _DISCOVERY_CATALOGS_CACHE["cats"] is not None and now - _DISCOVERY_CATALOGS_CACHE["at"] < 300:
        return _DISCOVERY_CATALOGS_CACHE["cats"]
    cats = []
    try:
        for row in q("SHOW CATALOGS"):
            name = str(row[0])
            if name == "system" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
                continue
            cats.append(name)
    except Exception:
        cats = []
    cats = sorted(cats)
    _DISCOVERY_CATALOGS_CACHE.update({"at": now, "cats": cats})
    return cats


def discover_schemas(catalog):
    ident(catalog)
    try:
        return sorted(str(r[0]) for r in q(f"SHOW SCHEMAS IN `{catalog}`") if r and r[0])
    except Exception:
        return []


def discover_tables(catalog, schema):
    ident(catalog)
    ident(schema)
    try:
        # SHOW TABLES rows are (database, tableName, isTemporary)
        rows = q(f"SHOW TABLES IN `{catalog}`.`{schema}`")
        return sorted(str(r[1]) for r in rows
                      if r and len(r) > 2 and str(r[1]) and str(r[2]) != "true")
    except Exception:
        return []


def discover_columns(catalog, schema, table):
    ident(catalog)
    ident(schema)
    _ident_or_404(table)
    try:
        rows = q(f"SELECT column_name, LOWER(data_type) FROM `{catalog}`.information_schema.columns "
                 f"WHERE table_schema = '{schema}' AND table_name = '{table}' "
                 f"ORDER BY ordinal_position")
        return [{"name": str(r[0]), "type": str(r[1] or "")} for r in rows if r and r[0]]
    except Exception:
        return []


def table_readable(catalog, schema, table):
    """Bounded read probe (SELECT ... LIMIT 1): the app principal must be able
    to read a table before it can be registered. No grant is ever issued."""
    ident(catalog)
    ident(schema)
    _ident_or_404(table)
    try:
        q(f"SELECT 1 FROM `{catalog}`.`{schema}`.`{table}` LIMIT 1")
        return True, ""
    except Exception as exc:
        return False, str(exc)[:200]


LOAD_TYPES = ("incremental", "full", "static")

_SETTINGS_EXT = (("catalog_name", "STRING"), ("schema_name", "STRING"),
                 ("domain", "STRING"), ("purpose", "STRING"), ("owner", "STRING"),
                 ("load_type", "STRING"), ("grain", "STRING"), ("enabled", "BOOLEAN"),
                 ("registered_by", "STRING"), ("registered_at", "STRING"))

_SETTINGS_EXT_ENSURED = set()


def ensure_table_settings_extended():
    """Extend table_settings for workspace registration (idempotent ADD COLUMN
    — never drops or rewrites rows) and migrate the original POC tables to
    fully qualified identities with explicit business domains."""
    cat = cur_catalog()
    if cat in _SETTINGS_EXT_ENSURED:
        return
    # One batched information_schema read replaces the ten per-column probes;
    # the original probe loop stays as the fallback when that read fails.
    cols = _table_columns(cat, "table_settings")
    if cols is None:
        for col, typ in _SETTINGS_EXT:
            have = q(f"SELECT 1 FROM `{cat}`.information_schema.columns "
                     f"WHERE table_schema = 'dqcc_config' AND table_name = 'table_settings' "
                     f"AND column_name = '{col}' LIMIT 1")
            if not have:
                q(f"ALTER TABLE {cat}.dqcc_config.table_settings ADD COLUMN {col} {typ}")
    else:
        for col, typ in _SETTINGS_EXT:
            if col not in cols["table_settings"]:
                q(f"ALTER TABLE {cat}.dqcc_config.table_settings ADD COLUMN {col} {typ}")
    # POC migration (idempotent; user edits preserved): backfill only rows that
    # still have NULL identity columns. One read replaces the former probe per
    # table, and the UPDATE runs only when a row actually needs backfilling —
    # an already-migrated deployment issues no writes here at all (this used
    # to fire three UPDATE statements on every cold page load).
    for (t,) in q(f"SELECT table_name FROM {cat}.dqcc_config.table_settings "
                  f"WHERE table_name IN ('customers', 'products', 'sales') "
                  f"AND (catalog_name IS NULL OR schema_name IS NULL "
                  f"OR domain IS NULL OR enabled IS NULL)"):
        q(f"UPDATE {cat}.dqcc_config.table_settings SET "
          f"catalog_name = COALESCE(catalog_name, '{cat}'), "
          f"schema_name = COALESCE(schema_name, '{SCHEMA}'), "
          f"domain = COALESCE(domain, table_name), "
          f"enabled = COALESCE(enabled, true) WHERE table_name = '{t}'")
    _SETTINGS_EXT_ENSURED.add(cat)


SETTINGS_VIEW_COLS = ("table_name", "schedule", "catalog_name", "schema_name", "domain",
                      "purpose", "owner", "load_type", "grain", "enabled",
                      "registered_by", "registered_at", "updated_at")


def fetch_registered_tables(include_disabled=True):
    """Registered tables with their business context. Registration (not monitor
    presence) is the source of truth for the monitored-objects hierarchy.
    Cached 30s per catalog (writes invalidate); the include_disabled filter
    is applied in Python so both views share one cached read."""
    ensure_table_settings_extended()
    cat = cur_catalog()
    now = time.time()
    if _REG_TABLES_CACHE["rows"] is None or _REG_TABLES_CACHE["cat"] != cat \
            or now - _REG_TABLES_CACHE["at"] > _META_TTL:
        allrows = []
        for row in q(f"SELECT {', '.join(SETTINGS_VIEW_COLS)} FROM "
                     f"{cat}.dqcc_config.table_settings"):
            d = dict(zip(SETTINGS_VIEW_COLS, row))
            d["fqtn"] = f"{d.get('catalog_name') or cat}.{d.get('schema_name') or SCHEMA}.{d['table_name']}"
            allrows.append(d)
        _REG_TABLES_CACHE.update({"at": now, "cat": cat, "rows": allrows})
    out = [dict(r) for r in _REG_TABLES_CACHE["rows"]
           if include_disabled or not (r.get("enabled") is False
                                        or str(r.get("enabled")).lower() == "false")]
    return out


def table_domain_map():
    """table_name -> set of matchable domain tokens: its registered SCHEMA
    (schema-level domain) and its registered business domain (legacy rows:
    domain == table name)."""
    try:
        out = {}
        for r in fetch_registered_tables(True):
            toks = {t for t in (r.get("schema_name"), r.get("domain")) if t}
            if toks:
                out[r["table_name"]] = out.get(r["table_name"], set()) | toks
        return out
    except Exception:
        return {}


_REG_LOC_CACHE = {"at": 0.0, "map": None}


def _registered_locations():
    """Cached table_name -> (catalog, schema) map (30s TTL; registration
    invalidates it)."""
    now = time.time()
    if _REG_LOC_CACHE["map"] is None or now - _REG_LOC_CACHE["at"] > 30:
        try:
            _REG_LOC_CACHE["map"] = {r["table_name"]: (r["catalog_name"], r["schema_name"])
                                     for r in fetch_registered_tables(True)
                                     if r.get("catalog_name") and r.get("schema_name")}
        except Exception:
            _REG_LOC_CACHE["map"] = {}
        _REG_LOC_CACHE["at"] = now
    return _REG_LOC_CACHE["map"]


def registered_location(table):
    """(catalog, schema) a registered table lives in, or the DQCC default.
    Single source of truth for where a monitored table's data lives: the rule
    engine, the diagnosis queries and the pipeline all resolve targets here."""
    loc = _registered_locations().get(table)
    return loc if loc else (cur_catalog(), SCHEMA)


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


def ist_str(ts):
    """Dashboard display helper: convert a stored 'YYYY-MM-DD HH:MM:SS'
    UTC timestamp into a readable IST string ('Wed 24 Dec 2026,
    10:37 AM IST') — same shape as the next-cycle display. Storage stays
    UTC; this is display-only. Falls back to the raw value when the
    timestamp can't be parsed or converted."""
    try:
        dt = datetime.strptime(str(ts)[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)
        if ZoneInfo is not None:
            dt = dt.astimezone(ZoneInfo("Asia/Kolkata"))
            return f"{dt.strftime('%a %d %b %Y')}, {_fmt_clock(dt.hour, dt.minute)} IST"
    except Exception:
        pass
    return str(ts)


app.jinja_env.globals["ist"] = ist_str


def alert_states_table():
    return f"{cur_catalog()}.dqcc_config.alert_states"


_ALERT_STATES_ENSURED = set()


def ensure_alert_states():
    cat = cur_catalog()
    if cat in _ALERT_STATES_ENSURED:
        return
    q(f"CREATE TABLE IF NOT EXISTS {alert_states_table()} "
      f"(monitor_id STRING, state STRING, updated_by STRING, updated_at STRING)")
    _ALERT_STATES_ENSURED.add(cat)


def fetch_alert_states():
    """monitor_id -> {'state', 'updated_at'} for manually triaged alerts (default Open)."""
    try:
        rows = q(f"SELECT monitor_id, state, updated_at FROM {alert_states_table()}")
    except Exception:  # table missing in an older DQCC deployment
        return {}
    return {r[0]: {"state": r[1], "updated_at": r[2]} for r in rows if r and r[0]}


# ---------------- issue lifecycle (PRD §13) ----------------
# Persistent per-monitor issue records: Open → Assigned → In Progress →
# Pending Revalidation → Resolved. Recurrence reopens a resolved issue;
# execution errors never create issues; Resolved is revalidation-gated (the
# underlying check must pass again). issue_history keeps every transition
# (system or human) for audit.
ISSUE_STATUSES = ["Open", "Assigned", "In Progress", "Pending Revalidation", "Resolved"]
OPEN_ISSUE_STATUSES = ["Open", "Assigned", "In Progress", "Pending Revalidation"]


def issues_table():
    return f"{cur_catalog()}.dqcc_config.quality_issues"


def issue_history_table():
    return f"{cur_catalog()}.dqcc_config.issue_history"


_ISSUE_SUPPORT_ENSURED = set()


def ensure_issue_support():
    """Idempotent DDL, guarded once-per-process per catalog — the two CREATE
    TABLE IF NOT EXISTS round trips previously ran on every issues/dashboard
    request."""
    cat = cur_catalog()
    if cat in _ISSUE_SUPPORT_ENSURED:
        return
    # Fast path: one batched information_schema read proves both tables exist
    # with the current column set — a current deployment skips the two CREATE
    # round trips and the fail_count probe entirely (this used to cost three
    # statements on every cold dashboard/issues/diagnose load).
    cols = _table_columns(cat, "quality_issues", "issue_history")
    if cols is not None and "fail_count" in cols["quality_issues"] and cols["issue_history"]:
        _ISSUE_SUPPORT_ENSURED.add(cat)
        return
    q(f"CREATE TABLE IF NOT EXISTS {issues_table()} (monitor_id STRING, table_name STRING, "
      f"metric STRING, column_name STRING, severity STRING, summary STRING, status STRING, "
      f"assigned_to STRING, detected_at STRING, last_fail_at STRING, last_pass_at STRING, "
      f"resolved_at STRING, reopened_count INT, fail_count INT, updated_at STRING, updated_by STRING)")
    q(f"CREATE TABLE IF NOT EXISTS {issue_history_table()} (monitor_id STRING, changed_at STRING, "
      f"from_status STRING, to_status STRING, actor STRING, note STRING, run_id STRING)")
    # Column evolution: fail_count (occurrence count of a recurring open
    # incident — Active Alerts) postdates the first deployment. ADD COLUMN IF
    # NOT EXISTS is rejected on this warehouse, so check information_schema
    # and issue a plain ADD COLUMN once per process per catalog.
    if cols is None:
        have = q(f"SELECT 1 FROM `{cat}`.information_schema.columns "
                 f"WHERE table_schema = 'dqcc_config' AND table_name = 'quality_issues' "
                 f"AND column_name = 'fail_count' LIMIT 1")
    else:
        have = "fail_count" in cols["quality_issues"]
    if not have:
        q(f"ALTER TABLE {issues_table()} ADD COLUMN fail_count INT")
    _ISSUE_SUPPORT_ENSURED.add(cat)


def _issue_severity(m, status):
    """Same severity mapping the dashboard alerts always used."""
    if status == "warning":
        return "INFO"
    return "CRITICAL" if m["severity"] == "critical" else "WARNING"


def _latest_issue_results():
    """monitor_id -> latest result row across BOTH result paths (ad-hoc
    monitor_results + scheduled_monitor_results), by executed_at."""
    rt = f"{cur_catalog()}.dqcc_results"
    out = {}
    for table in ("monitor_results", "scheduled_monitor_results"):
        try:
            rows = q(f"SELECT {', '.join(RESULT_COLS)} FROM {rt}.{table}")
        except Exception:
            continue
        for row in rows:
            d = dict(zip(RESULT_COLS, row))
            try:
                d["observed_value"] = float(d["observed_value"]) if d["observed_value"] is not None else None
                d["threshold"] = float(d["threshold"]) if d["threshold"] is not None else None
                d["weight"] = int(d["weight"]) if d["weight"] is not None else 0
            except (TypeError, ValueError):
                pass
            cur = out.get(d["monitor_id"])
            if cur is None or str(d.get("executed_at") or "") > str(cur.get("executed_at") or ""):
                out[d["monitor_id"]] = d
    return out


def fetch_issues():
    """monitor_id -> issue row from quality_issues."""
    try:  # self-heal the schema first: the diagnose route reaches this
        ensure_issue_support()  # without another ensure-protected path having
    except Exception:  # run — failures degrade exactly as the SELECT below
        pass
    cat = cur_catalog()
    now = time.time()
    if _ISSUES_CACHE["rows"] is None or _ISSUES_CACHE["cat"] != cat \
            or now - _ISSUES_CACHE["at"] > _META_TTL:
        try:
            _ISSUES_CACHE.update({
                "at": now, "cat": cat,
                "rows": q(f"SELECT monitor_id, table_name, metric, column_name, severity, summary, "
                          f"status, assigned_to, detected_at, last_fail_at, last_pass_at, resolved_at, "
                          f"reopened_count, fail_count, updated_at, updated_by FROM {issues_table()}")})
        except Exception:  # table not created yet
            return {}
    rows = _ISSUES_CACHE["rows"]
    out = {}
    for r in rows:
        if r and r[0]:
            out[r[0]] = {"monitor_id": r[0], "table_name": r[1], "metric": r[2],
                         "column_name": r[3], "severity": r[4], "summary": r[5], "status": r[6],
                         "assigned_to": r[7], "detected_at": r[8], "last_fail_at": r[9],
                         "last_pass_at": r[10], "resolved_at": r[11],
                         "reopened_count": int(r[12] or 0), "fail_count": int(r[13] or 0),
                         "updated_at": r[14], "updated_by": r[15]}
    return out


def _issue_history(mid, frm, to, actor, note="", run_id=""):
    q(f"INSERT INTO {issue_history_table()} (monitor_id, changed_at, from_status, to_status, actor, note, run_id) "
      f"VALUES ('{esc(mid)}', '{now_str()}', '{esc(frm or '')}', '{esc(to)}', '{esc(actor)}', "
      f"'{esc(note[:300])}', '{esc(run_id or '')}')")


_ISSUE_SYNC_STATE = {"ts": None}


def sync_issues(force=False):
    """Reconcile quality_issues with the latest results on both result paths:
    new fails open issues; a passing check resolves a Pending Revalidation
    issue (revalidation); resolved issues reopen on recurrence; execution
    errors never create or change issues. Throttled on the last-run marker."""
    hi = _header_info()
    if not force and _ISSUE_SYNC_STATE["ts"] == hi.get("last"):
        return
    ensure_issue_support()
    results = _latest_issue_results()
    issues = fetch_issues()
    mons = {m["monitor_id"]: m for m in fetch_monitors(status="deployed")}
    now = now_str()
    for mid, r in results.items():
        m = mons.get(mid)
        if m is None or r.get("status") == "execution_error":
            continue  # errors never create issues (PRD §13)
        st = r["status"]
        at = esc(str(r.get("executed_at") or ""))
        rid = str(r.get("run_id") or "")
        existing = issues.get(mid)
        if st in ("fail", "warning"):
            sev, summ = _issue_severity(m, st), esc(issue_summary(m, r)[:480])
            if existing is None:
                q(f"INSERT INTO {issues_table()} (monitor_id, table_name, metric, column_name, "
                  f"severity, summary, status, assigned_to, detected_at, last_fail_at, last_pass_at, "
                  f"resolved_at, reopened_count, fail_count, updated_at, updated_by) VALUES "
                  f"('{esc(mid)}', '{esc(m['table_name'])}', '{esc(m['metric'])}', "
                  f"'{esc(m.get('column_name') or '')}', '{esc(sev)}', '{summ}', 'Open', '', "
                  f"'{at}', '{at}', NULL, NULL, 0, 1, '{now}', 'system')")
                _issue_history(mid, "", "Open", "system", "check failed", rid)
            elif existing["status"] in ("Resolved", "Pending Revalidation"):
                q(f"UPDATE {issues_table()} SET status = 'Open', severity = '{esc(sev)}', "
                  f"summary = '{summ}', last_fail_at = '{at}', resolved_at = NULL, "
                  f"reopened_count = {existing['reopened_count'] + 1}, "
                  f"fail_count = {existing['fail_count'] + 1}, updated_at = '{now}', "
                  f"updated_by = 'system' WHERE monitor_id = '{esc(mid)}'")
                _issue_history(mid, existing["status"], "Open", "system", "reopened: check failed again", rid)
            else:
                # Recurring unresolved incident: bump the occurrence count
                # (fail_count) and refresh last_fail_at only when this fail is
                # newer than the stored one, so re-syncing the same result
                # never double-counts. Assignment, status, comments and
                # history columns are left untouched.
                if at > str(existing.get("last_fail_at") or ""):
                    q(f"UPDATE {issues_table()} SET severity = '{esc(sev)}', summary = '{summ}', "
                      f"last_fail_at = '{at}', fail_count = {existing['fail_count'] + 1}, "
                      f"updated_at = '{now}', updated_by = 'system' WHERE monitor_id = '{esc(mid)}'")
                elif (sev != existing.get("severity")
                      or str(issue_summary(m, r)[:480]) != str(existing.get("summary") or "")):
                    # Derived display fields changed (e.g. an edited threshold):
                    # propagate them. An unchanged recurring fail no longer
                    # rewrites the row — this UPDATE used to fire once per open
                    # issue on every sync cycle, churning updated_at/updated_by.
                    q(f"UPDATE {issues_table()} SET severity = '{esc(sev)}', summary = '{summ}', "
                      f"updated_at = '{now}', updated_by = 'system' "
                      f"WHERE monitor_id = '{esc(mid)}'")
        elif st == "pass" and existing is not None:
            # Record the pass only when it is newer than the stored one —
            # re-syncing the same result must not rewrite unchanged rows (nor
            # overwrite a newer last_pass_at with an older one).
            if at > str(existing.get("last_pass_at") or ""):
                q(f"UPDATE {issues_table()} SET last_pass_at = '{at}', updated_at = '{now}', "
                  f"updated_by = 'system' WHERE monitor_id = '{esc(mid)}'")
            if existing["status"] == "Pending Revalidation":
                q(f"UPDATE {issues_table()} SET status = 'Resolved', resolved_at = '{at}', "
                  f"updated_at = '{now}', updated_by = 'system' WHERE monitor_id = '{esc(mid)}'")
                _issue_history(mid, "Pending Revalidation", "Resolved", "system",
                               "revalidated: check passed", rid)
    _ISSUE_SYNC_STATE["ts"] = hi.get("last")


def _latest_result_statuses(mids):
    """Latest status per monitor across BOTH result tables, in 2 total queries
    (batched IN list) instead of 2 per issue — fixes the issues-page N+1."""
    mids = [m for m in dict.fromkeys(mids) if m]
    out = {}
    if not mids:
        return out
    rt = f"{cur_catalog()}.dqcc_results"
    inlist = ", ".join(f"'{esc(m)}'" for m in mids)
    for table in ("monitor_results", "scheduled_monitor_results"):
        try:
            rows = q(f"SELECT monitor_id, status, executed_at FROM {rt}.{table} "
                     f"WHERE monitor_id IN ({inlist})")
        except Exception:
            continue
        for mid, status, executed_at in rows:
            at = str(executed_at or "")
            cur = out.get(mid)
            if cur is None or at > cur[1]:
                out[mid] = (status, at)
    return {mid: st for mid, (st, _) in out.items()}


def _latest_result_status(mid):
    """Latest status for one monitor across BOTH result tables (revalidation
    gate) — thin wrapper over the batched lookup."""
    return _latest_result_statuses([mid]).get(mid)


def latest_results():
    """monitor_id -> latest result row (by executed_at)."""
    cols = ", ".join(f"r.{c}" for c in RESULT_COLS)
    cat = cur_catalog()
    rt = f"{cat}.dqcc_results.monitor_results"
    sql = (f"SELECT {cols} FROM {rt} r "
           f"JOIN (SELECT monitor_id, MAX(executed_at) AS mx FROM {rt} "
           f"GROUP BY monitor_id) x ON r.monitor_id = x.monitor_id AND r.executed_at = x.mx")
    now = time.time()
    if _LATEST_RESULTS_CACHE["rows"] is None or _LATEST_RESULTS_CACHE["cat"] != cat \
            or now - _LATEST_RESULTS_CACHE["at"] > _META_TTL:
        _LATEST_RESULTS_CACHE.update({"at": now, "cat": cat, "rows": q(sql)})
    out = {}
    for row in _LATEST_RESULTS_CACHE["rows"]:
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


def run_history(tables=None):
    """Per-run overall scores (optionally restricted to the given table set),
    oldest first (FR-11 run history). Domain selection filters this history."""
    by_run = {}
    cat = cur_catalog()
    now = time.time()
    if _RUN_HISTORY_CACHE["rows"] is None or _RUN_HISTORY_CACHE["cat"] != cat \
            or now - _RUN_HISTORY_CACHE["at"] > _META_TTL:
        _RUN_HISTORY_CACHE.update({
            "at": now, "cat": cat,
            "rows": q(f"SELECT run_id, table_name, status, weight, executed_at "
                      f"FROM {cat}.dqcc_results.monitor_results")})
    for run_id, tname, status, weight, executed_at in _RUN_HISTORY_CACHE["rows"]:
        if tables is not None and tname not in tables:
            continue
        v = by_run.setdefault(run_id, {"executed_at": executed_at, "total": 0, "earned": 0.0})
        if status != "execution_error":
            v["total"] += int(weight or 0)
            v["earned"] += int(weight or 0) * CREDIT.get(status, 0.0)
    runs = sorted(by_run.items(), key=lambda kv: kv[1]["executed_at"])
    return [{"run_id": rid, "executed_at": v["executed_at"],
             "score": round(v["earned"] / v["total"] * 100, 1) if v["total"] else None}
            for rid, v in runs]


# ---------------- column-type compatibility (PRD §9) ----------------
# Which column types each metric can run on. "any" = no restriction.
# Table-level metrics never take a column. The form mirrors this map for
# live guidance, but the server re-validates — the engine cannot be bypassed.
TYPE_COMPAT = {
    "null_percent": "any", "null_count": "any", "blank_count": "string",
    "duplicate_count": "any", "uniqueness": "any", "duplicate_percent": "any",
    "distinct_count": "any", "format_validity": "string", "domain_validity": "string",
    "range_validity": "number", "negative_count": "number",
    "freshness": "time", "last_updated_time": "time", "freshness_delay": "time",
    "referential_integrity": "any", "consistency": "any",
}
_NUMBER_PREFIXES = ("int", "bigint", "double", "float", "decimal")
_TIME_PREFIXES = ("timestamp", "date")


def _type_family(typ):
    t = str(typ or "").lower()
    if any(t.startswith(p) for p in _NUMBER_PREFIXES):
        return "number"
    if any(t.startswith(p) for p in _TIME_PREFIXES):
        return "time"
    return "string"


def _validate_metric_column(metric, column, col_types, params):
    """Reject a check that cannot run on the chosen column (server-side)."""
    if not column:
        return
    typ = col_types.get(column)
    if typ is None:
        raise ValueError(f"column '{column}' does not exist in this table")
    fam = TYPE_COMPAT.get(metric, "any")
    if fam != "any" and _type_family(typ) != fam:
        raise ValueError(f"{metric_label(metric)} cannot run on column '{column}' ({typ}) — it needs a {fam} column")
    if metric == "consistency":
        for c in [params.get("value_col")] + list(params.get("factor_cols") or []):
            if c and _type_family(col_types.get(c) or "") != "number":
                raise ValueError(f"Consistency needs numeric columns — '{c}' is not numeric in this table")
    if metric == "freshness_delay":
        ing = params.get("ingestion_column")
        if ing and ing not in col_types:
            raise ValueError(f"ingestion column '{ing}' does not exist in this table")


# ---------------- rule engine (SQL) ----------------


def build_sql(m):
    """The exact SQL the engine runs for a monitor (also shown read-only, FR-20)."""
    metric, col = m["metric"], m.get("column_name") or ""
    p = m.get("params") or {}
    t = fq(m["table_name"])
    if metric == "schema_check":
        rc, rs = registered_location(m["table_name"])
        return (f"SELECT column_name, LOWER(data_type) AS data_type FROM `{rc}`.information_schema.columns "
                f"WHERE table_schema = '{rs}' AND table_name = '{esc(m['table_name'])}'")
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


def _disabled_tables():
    """Registered tables explicitly disabled (enabled = false). Step 6: only
    enabled and deployed monitors participate in execution and scoring. A
    registry lookup failure falls back to 'nothing disabled' — a broken
    registry must not block check runs."""
    try:
        rows = fetch_registered_tables(include_disabled=True)
    except Exception:
        return set()
    out = set()
    for r in rows:
        val = r.get("enabled")
        if r.get("table_name") and (val is False or str(val).lower() == "false"):
            out.add(r["table_name"])
    return out


def _eligible_monitors(tables=None):
    """Deployed monitors on enabled registered tables — the execution and
    scoring participant set (Step 6)."""
    mons = [m for m in fetch_monitors(status="deployed")
            if tables is None or m["table_name"] in tables]
    bad = _disabled_tables()
    if bad:
        mons = [m for m in mons if m["table_name"] not in bad]
    return mons


def run_checks(tables=None, monitors=None, run_id=None, on_check=None):
    """Execute deployed monitors (optionally for given tables) and persist results."""
    run_id = run_id or uuid.uuid4().hex[:12]
    executed_at = now_str()
    if monitors is None:  # default path filters to deployed + enabled tables
        mons = _eligible_monitors(tables)
    else:  # pre-filtered list supplied (async Run All Checks path)
        mons = [m for m in monitors if tables is None or m["table_name"] in tables]
    rows = []
    for i, m in enumerate(mons):
        if on_check:  # real progress hook: fires as each check is about to run
            try:
                on_check(m, i, len(mons))
            except Exception:
                pass  # a progress hook must never fail the run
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
    try:  # issues follow immediately on the ad-hoc result path
        sync_issues(force=True)
    except Exception:
        pass  # a failed issue sync must never fail the run itself
    return run_id, len(rows)


# ---------------- Run All Checks execution status (Step 6) ----------------
# The dashboard run executes in a background thread so the POST returns
# immediately; this registry carries REAL progress — counters are updated by
# run_checks callbacks as checks actually execute. Nothing is simulated.
# Single-process by design: an app restart loses the registry and the status
# endpoint then reports state=unknown (the UI shows an indeterminate bar and
# says so, rather than inventing progress).

_RUN_STATE = {}
_RUN_LOCK = threading.Lock()


def _run_state():
    with _RUN_LOCK:
        return dict(_RUN_STATE)


def _run_state_update(**kw):
    with _RUN_LOCK:
        _RUN_STATE.update(kw)


def _wants_json():
    return request.headers.get("X-Requested-With") == "fetch"


def _run_stats(run_id):
    """Result summary for a finished run, read back from the results table."""
    counts = {"pass": 0, "warning": 0, "fail": 0, "execution_error": 0}
    total, earned = 0, 0.0
    try:
        for status, cnt, wsum in q(
                f"SELECT status, COUNT(*), COALESCE(SUM(weight), 0) FROM {RESULTS_TABLE} "
                f"WHERE run_id = '{esc(run_id)}' GROUP BY status"):
            counts[status] = counts.get(status, 0) + int(cnt or 0)
            if status != "execution_error":  # same exclusion as compute_scores
                total += int(wsum or 0)
                earned += int(wsum or 0) * CREDIT.get(status, 0.0)
    except Exception:
        pass  # best-effort: the run itself is already recorded
    return {"executed": sum(counts.values()), "counts": counts,
            "score": round(earned / total * 100, 1) if total else None}


def _execute_run_all(run_id, started_ts, mons, catalog=None):
    """Thread body: run the checks, record real progress, then summarize."""
    _RUN_CATALOG.set(catalog)  # cur_catalog() reads this outside request context
    try:
        def _prog(m, idx, total):
            _run_state_update(completed=idx, current_table=m["table_name"], total=total)
        _run_id, n = run_checks(monitors=mons, run_id=run_id, on_check=_prog)
        stats = _run_stats(_run_id)
        finished = time.time()
        with _RUN_LOCK:
            _RUN_STATE.update({"state": "completed", "completed": n, "current_table": None,
                               "finished_ts": finished,
                               "finished_at": datetime.fromtimestamp(finished, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                               "duration_s": round(finished - started_ts, 1),
                               "stats": stats})
    except Exception as exc:  # execution failure — distinct from rule failures
        with _RUN_LOCK:
            _RUN_STATE.update({"state": "error", "current_table": None,
                               "finished_ts": time.time(),
                               "error": str(exc)[:300]})


# ---------------- routes ----------------


_HEADER_CACHE = {"at": 0.0, "last": None, "sched": 0}
_LAST_SYNC = {"ts": None}  # real time of the last Sync Now cache refresh (process-local)


def _header_info():
    """Last check-run timestamp (ad-hoc or scheduled) + scheduled-table count
    for the top bar (60s cache; Sync Now refreshes it)."""
    if time.time() - _HEADER_CACHE["at"] > 60:
        last, sched = None, 0
        try:
            rows = q(f"SELECT MAX(executed_at) FROM {cur_catalog()}.dqcc_results.monitor_results")
            last = rows[0][0] if rows and rows[0] else None
        except Exception:
            pass
        try:
            rows = q(f"SELECT MAX(executed_at) FROM {cur_catalog()}.dqcc_results.scheduled_monitor_results")
            if rows and rows[0] and (last is None or str(rows[0][0]) > str(last)):
                last = rows[0][0]
        except Exception:
            pass
        try:
            rows = q(f"SELECT COUNT(*) FROM {SETTINGS_TABLE} "
                     f"WHERE schedule IS NOT NULL AND schedule <> 'on-demand'")
            sched = int(rows[0][0] or 0) if rows else 0
        except Exception:
            sched = 0
        _HEADER_CACHE.update({"at": time.time(), "last": last, "sched": sched})
    return _HEADER_CACHE


@app.context_processor
def inject_globals():
    role = session.get("role")
    ctx = {"catalog": cur_catalog(), "schema": SCHEMA, "klasses": STATUS_CLASSES,
           "current_user": session.get("user"), "current_user_name": session.get("user_name") or session.get("user"),
           "current_role": role,
           "is_admin": role_rank(role) >= 5,
           "can_author": role in AUTHOR_ROLES,
           "can_run": role_rank(role) >= 3,
           "can_gate": role_rank(role) >= 4,
           "can_assign": role_rank(role) >= 2,
           "role_spec": ROLES.get(role or "")}
    _dom = str(session.get("domain") or "all").strip()
    ctx["user_domains_label"] = ("All authorized domains" if _dom.lower() in ("", "all")
                                 else _dom)
    if session.get("user"):
        # top-nav domain selector (PRD §4): the grant is the ceiling — the
        # selection can only narrow what the grant already allows.
        granted = (session.get("domain") or "all").strip()
        pool = (all_domains() if granted.lower() == "all"
                else [d.strip() for d in granted.split(",") if d.strip()])
        hi = _header_info()
        try:
            last_ago = ago_str(hi["last"]) if hi["last"] else None
        except Exception:
            last_ago = None
        # next scheduled cycle from the Job's real schedule (read-only Jobs
        # API, cached); "cycle paused" when the Job is paused, "" when the
        # schedule cannot be read — never assumed or hardcoded
        _job = _scheduled_job_info()
        _cyc = _cycle_fields(_job)
        if _job and _job.get("paused"):
            nav_next_run = "cycle paused"
        else:
            nav_next_run = (_cyc or {}).get("next_run") or ""
        # real last Sync Now cache refresh — distinct from check executions
        try:
            nav_sync_ago = ago_str(_LAST_SYNC["ts"]) if _LAST_SYNC["ts"] else None
        except Exception:
            nav_sync_ago = None
        # preserve all_domains() ordering (schema-level domains first) while
        # deduping — no alphabetical sort, so retail_raw leads the nav options
        _seen, nav_pool = set(), []
        for d in pool:
            if d and d not in _seen:
                _seen.add(d)
                nav_pool.append(d)
        _nav_cats, _nav_schemas, _nav_tables, _nav_locmap = location_pools()
        ctx.update(nav_domains=nav_pool, nav_sel=session.get("sel_domains"),
                   nav_catalogs=_nav_cats, nav_schemas=_nav_schemas,
                   nav_tables=_nav_tables, nav_locmap=_nav_locmap,
                   nav_sel_cat=session.get("sel_catalogs"),
                   nav_sel_tables=session.get("sel_tables"),
                   nav_sel_schemas=session.get("sel_schemas"),
                   nav_last_ago=last_ago, nav_sched=hi["sched"],
                   nav_next_run=nav_next_run, nav_sync_ago=nav_sync_ago)
    return ctx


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
    the token. Currently unused by the routes; kept for future per-user
    Databricks-side checks."""
    tok = request.headers.get("x-forwarded-access-token")
    if not tok:
        return None
    try:
        return WorkspaceClient(host=os.environ.get("DATABRICKS_HOST") or w.config.host, token=tok)
    except Exception:
        return None


_GRANT_CACHE = {"rows": {}}     # email -> (ts, (role, domain) or (None, None))
_USER_ROW_CACHE = {"rows": {}}  # email -> (ts, row dict or None)
_USER_CACHE_TTL = 60.0  # logins repeat within minutes; any app_users write
                        # clears both (via _meta_cache_invalidate) so grant
                        # changes made under Users stay immediately effective


def fetch_grant(email):
    """(role, domain) of the latest active grant, or (None, None).
    Cached 60s per email — the login path runs this repeatedly; app_users
    writes invalidate the cache so new grants take effect at once."""
    ent = _GRANT_CACHE["rows"].get(email)
    now = time.time()
    if ent and now - ent[0] < _USER_CACHE_TTL:
        return ent[1]
    rows = q(f"SELECT role, COALESCE(domain, 'all') FROM {APP_USERS_TABLE} "
             f"WHERE lower(email) = '{esc(email)}' AND status = 'active' "
             f"ORDER BY granted_at DESC LIMIT 1")
    out = (rows[0][0], rows[0][1]) if rows and rows[0] else (None, None)
    _GRANT_CACHE["rows"][email] = (now, out)
    return out


_APP_USERS_COLS_ENSURED = set()


def ensure_app_users_columns():
    """Add user_name / updated_at to app_users if an older deployment lacks them
    (reuse the existing user-management table — no new backend table).
    Once-per-process per catalog: the two information_schema probes previously
    ran on every request that touched users or assignees."""
    if CATALOG in _APP_USERS_COLS_ENSURED:
        return
    try:
        # One batched information_schema read replaces the two per-column probes.
        cols = _table_columns(CATALOG, "app_users")
        if cols is None:
            for col, typ in (("user_name", "STRING"), ("updated_at", "STRING")):
                have = q(f"SELECT 1 FROM `{CATALOG}`.information_schema.columns "
                         f"WHERE table_schema = 'dqcc_config' AND table_name = 'app_users' "
                         f"AND column_name = '{col}' LIMIT 1")
                if not have:
                    q(f"ALTER TABLE {APP_USERS_TABLE} ADD COLUMN {col} {typ}")
        else:
            for col, typ in (("user_name", "STRING"), ("updated_at", "STRING")):
                if col not in cols["app_users"]:
                    q(f"ALTER TABLE {APP_USERS_TABLE} ADD COLUMN {col} {typ}")
        _APP_USERS_COLS_ENSURED.add(CATALOG)
    except Exception:
        pass


def fetch_user_row(email):
    """Latest app_users row for the email regardless of status, or None.
    Cached 60s per email (same store and invalidation as fetch_grant)."""
    ent = _USER_ROW_CACHE["rows"].get(email)
    now = time.time()
    if ent and now - ent[0] < _USER_CACHE_TTL:
        return ent[1]
    rows = q(f"SELECT email, COALESCE(user_name, ''), role, status, "
             f"COALESCE(domain, 'all'), granted_by, granted_at, "
             f"COALESCE(updated_at, granted_at) FROM {APP_USERS_TABLE} "
             f"WHERE lower(email) = '{esc(email)}' ORDER BY granted_at DESC LIMIT 1")
    if not rows:
        row = None
    else:
        r = rows[0]
        row = {"email": r[0], "user_name": r[1], "role": r[2], "status": r[3],
               "domain": r[4], "granted_by": r[5], "granted_at": r[6], "updated_at": r[7]}
    _USER_ROW_CACHE["rows"][email] = (now, row)
    return row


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


_ALL_DOMAINS_CACHE = {"at": 0.0, "v": None}


def all_domains():
    """Selectable domains, schema-level first: the ACTUAL schemas of
    registered tables (schema-level domains), then the registered business
    domains, then the legacy per-table domains derived from monitors (the
    original POC domains are the table names themselves — grants in app_users
    keep working unchanged). Cached 60s: the top-bar selector reads it on
    every page (Sync Now resets)."""
    if _ALL_DOMAINS_CACHE["v"] is None or time.time() - _ALL_DOMAINS_CACHE["at"] > 60:
        out, seen = [], set()

        def _add(v):
            if v and v not in seen:
                seen.add(v)
                out.append(v)
        try:
            reg = fetch_registered_tables(True)
            for r in reg:
                _add(r.get("schema_name"))       # schema-level domains first
            for r in reg:
                _add(r.get("domain"))            # registered business domains
        except Exception:
            pass
        try:
            for t in sorted({m["table_name"] for m in fetch_monitors(include_removed=True)}):
                _add(t)                          # legacy table-name domains
        except Exception:
            pass
        _ALL_DOMAINS_CACHE.update({"at": time.time(), "v": out})
    return _ALL_DOMAINS_CACHE["v"]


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


def _fmt_percent_value(v):
    """Percent display: one decimal place — but small non-zero values must
    not round to '0.0%', so precision widens until the value is visible
    (0.04 stays '0.04%'); anything below 0.0001% shows an honest floor.
    Display only; scoring uses raw numbers."""
    if v and abs(v) < 0.05:
        sign = "-" if v < 0 else ""
        s = f"{abs(v):.4f}".rstrip("0").rstrip(".")
        return (sign + s + "%") if s and s != "0" else "<0.0001%"
    return f"{v:.1f}%"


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
        return _fmt_percent_value(v)
    return f"{v:g}"


app.jinja_env.globals["fmt_obs"] = fmt_observed

# Plain-English display labels for the full-screen diagnosis view.
app.jinja_env.globals["status_label"] = lambda s: STATUS_LABELS.get(str(s or "").lower(), s or "")
app.jinja_env.globals["class_label"] = lambda c: CLASS_LABELS.get(str(c or "").strip().upper(), c or "")
app.jinja_env.globals["verdict_label"] = lambda v: VERDICT_LABELS.get(str(v or "").strip().upper(), v or "")


def fmt_pct(v):
    """Score display: one decimal place, e.g. 85.4%; small non-zero values
    keep enough precision to stay visible (0.04%, not 0.0%)."""
    if v is None:
        return "—"
    try:
        return _fmt_percent_value(float(v))
    except (TypeError, ValueError):
        return str(v)


app.jinja_env.globals["fmt_pct"] = fmt_pct


# ---------------- friendly display helpers (UI redesign, display-only) ------
# Plain-English wording for the business-facing pages. Nothing here changes the
# rule engine, stored values, scoring or validation semantics.


def metric_label(metric):
    """Business-friendly name of a check, e.g. duplicate_count -> Duplicate key values."""
    return (METRIC_LABELS.get(metric) or (metric, "", ""))[0]


def metric_question(metric):
    """The plain-English question a check answers (form labels, previews)."""
    return (METRIC_LABELS.get(metric) or ("", METRICS.get(metric, metric), ""))[1]


def metric_unit(metric):
    """Display unit for thresholds/observations: '%', ' days', ' h' or ''."""
    return (METRIC_LABELS.get(metric) or ("", "", ""))[2]


def quality_finding(m, r=None):
    """Plain-English one-liner for a monitor: the rule it enforces and, when a
    latest-result row r is given, what the last run observed. Display-only."""
    metric, col = m["metric"], m.get("column_name") or ""
    p = m.get("params") or {}
    thr = m.get("threshold")
    target = f"column {col}" if col else "the table"
    if metric == "row_count":
        lo = p.get("min_rows") if p.get("min_rows") is not None else 0
        hi = p.get("max_rows") if p.get("max_rows") is not None else "no upper limit"
        rule = f"Row count in this table is expected between {lo} and {hi}"
    elif metric == "distinct_count":
        rule = (f"{metric_label(metric)} in {target}: at least "
                f"{fmt_observed(metric, thr)} expected")
    else:
        rule = (f"{metric_label(metric)} in {target}: allowed up to "
                f"{fmt_observed(metric, thr)}")
    if not r:
        return rule + "."
    obs = fmt_observed(metric, r.get("observed_value"))
    st = r.get("status")
    if st == "pass":
        return f"{rule} — OK right now (observed {obs})."
    if st == "warning":
        return f"{rule} — close to the limit (observed {obs})."
    if st == "fail":
        return f"{rule} — limit exceeded (observed {obs})."
    if st == "execution_error":
        return rule + " — the check could not run; see Diagnose for the error."
    return rule + "."


def health_label(score):
    """Business-friendly health pill for a DQ score: (text, css class)."""
    if score is None:
        return ("Not yet scored", "err")
    if score >= 90:
        return ("Healthy", "pass")
    if score >= 70:
        return ("Needs attention", "warn")
    return ("At risk", "fail")


app.jinja_env.globals["metric_label"] = metric_label
app.jinja_env.globals["metric_question"] = metric_question
app.jinja_env.globals["metric_unit"] = metric_unit
app.jinja_env.globals["finding"] = quality_finding
app.jinja_env.globals["health"] = health_label


def human_col(col):
    """Column name for prose: product_id -> 'product ID', email -> 'email'."""
    if not col:
        return ""
    return " ".join((p.upper() if p == "id" else p) for p in str(col).split("_"))


def issue_summary(m, r=None):
    """Short, metric-specific, plain-English one-liner for the issues list:
    phrased directly from the latest observed value, with no threshold jargon
    (the exact numbers live in the per-issue details row). Display-only."""
    metric, col = m["metric"], m.get("column_name") or ""
    p = m.get("params") or {}
    st = (r or {}).get("status")
    if st == "pass":
        return "No issues detected in the latest run."
    if st == "execution_error":
        return "This check could not run — open Investigate for the error details."
    obs = (r or {}).get("observed_value")
    if obs is None:
        return f"{metric_label(metric)}: check has not run yet."
    try:
        f = float(obs)
        n = int(f) if f.is_integer() else f
    except (TypeError, ValueError):
        n = obs
    hc = human_col(col)
    tbl = m.get("table_name") or "the table"
    s = "s" if n != 1 else ""
    isare = "is" if n == 1 else "are"
    hashave = "has" if n == 1 else "have"
    if metric == "null_percent":
        return f"{fmt_observed(metric, obs)} of {hc} values are missing"
    if metric == "null_count":
        return f"{n} missing {hc} value{s}"
    if metric == "blank_count":
        return f"{n} blank {hc} value{s} found"
    if metric in ("duplicate_count", "uniqueness"):
        return f"{n} duplicate {hc} occurrence{s} detected"
    if metric == "duplicate_percent":
        return f"{fmt_observed(metric, obs)} of {hc} values are duplicates"
    if metric == "format_validity":
        return f"{n} {hc} value{s} {isare} badly formatted"
    if metric == "domain_validity":
        return f"{n} {hc} value{s} {isare} not on the allowed list"
    if metric == "range_validity":
        return f"{n} {hc} value{s} {isare} outside the expected range"
    if metric == "negative_count":
        return f"{n} negative {hc} value{s} found"
    if metric == "distinct_count":
        return f"Only {n} distinct {hc} value{s} found"
    if metric == "referential_integrity":
        return f"{n} {hc} value{s} {hashave} no match in {p.get('ref_table') or 'the referenced table'}"
    if metric == "consistency":
        return f"{n} row{s} where the total does not equal the sum of its parts"
    if metric == "freshness":
        return f"Newest {tbl} record is {n} day{s} old"
    if metric == "freshness_delay":
        return f"{tbl} data lands up to {n} hour{s} behind business time"
    if metric == "last_updated_time":
        return f"{tbl} was last updated {n} hour{s} ago"
    if metric == "row_count":
        return f"{tbl} currently holds {n} row{s}"
    if metric == "row_count_deviation":
        return f"{tbl} row count is {fmt_observed(metric, obs)} off expectations"
    if metric == "schema_check":
        if n:
            return f"{n} schema change{s} detected in {tbl}"
        return f"Schema of {tbl} differs from expectations"
    return f"{metric_label(metric)}: {fmt_observed(metric, obs)} observed"


app.jinja_env.globals["summary"] = issue_summary


def plain_result(m, r=None):
    """Business-friendly two-sentence reading of the recorded validation
    result, for the diagnosis Issue Summary: first what the latest run found
    (phrased from the actual observed value), then the rule that should hold.
    Covers every metric in METRICS with plain wording - no threshold jargon;
    the raw numbers stay in the collapsible technical section. Display-only:
    the rule engine, stored values and scoring are untouched."""
    metric, col = m["metric"], m.get("column_name") or ""
    p = m.get("params") or {}
    thr = m.get("threshold")
    hc = human_col(col) or "value"
    tbl = m.get("table_name") or "the table"
    st = (r or {}).get("status")
    obs = (r or {}).get("observed_value")
    try:
        f = float(obs)
        n = int(f) if f.is_integer() else f
    except (TypeError, ValueError):
        n = obs
    s = "" if n == 1 else "s"
    # second sentence: the rule that should hold, in business language
    if metric in ("duplicate_count", "uniqueness", "duplicate_percent"):
        rule = f"Each {hc} should be unique."
    elif metric in ("null_percent", "null_count", "blank_count"):
        rule = f"Every {hc} value should be filled in."
    elif metric == "format_validity":
        rule = f"Every {hc} should match the expected format."
    elif metric == "range_validity":
        rule = f"Every {hc} should be within the allowed range."
    elif metric == "domain_validity":
        rule = f"Every {hc} should be on the allowed list."
    elif metric == "negative_count":
        rule = f"{hc} values should not be negative."
    elif metric == "distinct_count":
        rule = f"At least {fmt_observed(metric, thr)} distinct {hc} values are expected."
    elif metric == "referential_integrity":
        ref = p.get("ref_table") or "the referenced table"
        rule = f"Every {hc} should exist in {ref}."
    elif metric == "consistency":
        rule = "Each total should equal the sum of its parts."
    elif metric == "freshness":
        rule = f"Data should be no more than {fmt_observed(metric, thr)} day{'' if (thr or 0) == 1 else 's'} old."
    elif metric == "last_updated_time":
        rule = f"It should be updated at least every {fmt_observed(metric, thr)} hour{'' if (thr or 0) == 1 else 's'}."
    elif metric == "freshness_delay":
        rule = f"Ingestion should lag business time by no more than {fmt_observed(metric, thr)} hour{'' if (thr or 0) == 1 else 's'}."
    elif metric == "row_count":
        lo, hi = p.get("min_rows"), p.get("max_rows")
        if lo is None and hi is None:
            rule = "The row count should stay within the expected bounds."
        elif hi is None:
            rule = f"It should hold at least {lo} rows."
        else:
            rule = f"It should hold between {lo} and {hi} rows."
    elif metric == "row_count_deviation":
        rule = f"It should stay within {fmt_observed(metric, thr)} of the expected row count."
    elif metric == "schema_check":
        rule = "Columns and types should match the expected schema."
    else:
        rule = f"Expected at most {fmt_observed(metric, thr)} {metric_label(metric)}."
    # first sentence: what the latest run actually found
    if st == "pass":
        found = "No issues detected in the latest run"
    elif st == "execution_error":
        found = "This check could not run"
    elif obs is None:
        found = f"{metric_label(metric)}: check has not run yet"
    elif metric in ("duplicate_count", "uniqueness"):
        found = (f"1 {hc} appears more than once" if n == 1
                 else f"{n} {hc}s appear more than once")
    elif metric == "duplicate_percent":
        found = f"{fmt_observed(metric, obs)} of {hc} values are duplicates"
    elif metric == "null_percent":
        found = f"{fmt_observed(metric, obs)} of {hc} values are missing"
    elif metric == "null_count":
        found = f"{n} {hc} value{s} are missing"
    elif metric == "blank_count":
        found = f"{n} {hc} value{s} are blank"
    elif metric == "format_validity":
        found = f"{n} {hc} value{s} do{'es' if n == 1 else ''} not match the expected format"
    elif metric == "range_validity":
        found = f"{n} {hc} value{s} fall{'s' if n == 1 else ''} outside the allowed range"
    elif metric == "domain_validity":
        found = f"{n} {hc} value{s} are not on the allowed list"
    elif metric == "negative_count":
        found = f"{n} {hc} value{s} are negative"
    elif metric == "distinct_count":
        found = f"Only {n} distinct {hc} value{s} are present"
    elif metric == "referential_integrity":
        ref = p.get("ref_table") or "the referenced table"
        found = f"{n} {hc} value{s} have no match in {ref}"
    elif metric == "consistency":
        found = f"{n} row{s} have a total that does not equal the sum of its parts"
    elif metric == "freshness":
        found = f"The newest record in {tbl} is {n} day{s} old"
    elif metric == "last_updated_time":
        found = f"{tbl} was last updated {n} hour{s} ago"
    elif metric == "freshness_delay":
        found = f"{tbl} data lands up to {n} hour{s} behind business time"
    elif metric == "row_count":
        found = f"{tbl} currently holds {n} rows"
    elif metric == "row_count_deviation":
        found = f"The {tbl} row count is {fmt_observed(metric, obs)} off expectations"
    elif metric == "schema_check":
        found = f"{n} schema change{s} detected in {tbl}"
    else:
        found = f"{metric_label(metric)}: {fmt_observed(metric, obs)} observed"
    return f"{found}. {rule}"


app.jinja_env.globals["plain_result"] = plain_result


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
    """Domain visibility: a table is visible when its NAME is in the granted
    domain set (legacy model), its REGISTERED SCHEMA is (schema-level
    domain), or its registered business domain is."""
    dom = allowed_domain()
    if dom is None:
        return sorted(tables)
    tdoms = table_domain_map()
    return sorted(t for t in tables if t in dom
                  or bool(tdoms.get(t) and tdoms[t] & dom))


def require_table_visible(table):
    dom = allowed_domain()
    if dom is None:
        return
    if table not in dom and not (table_domain_map().get(table) or set()) & dom:
        abort(403)


# ---------------- top-bar catalog/schema filter (same staged panel as the
# domain chips; session keys sel_catalogs / sel_schemas, None = no filter) ----------------


def registered_visible(reg):
    """Registered rows visible under the domain grant + chip selection.
    Single shared rule (dashboard list, tables tree and the filter option
    pools use it): a row is visible when its table NAME, registered business
    DOMAIN or registered SCHEMA is in the allowed domain set."""
    dom = allowed_domain()
    if dom is None:
        return list(reg)
    return [r for r in reg
            if r["table_name"] in dom
            or (r.get("domain") and r["domain"] in dom)
            or (r.get("schema_name") and r["schema_name"] in dom)]


_LOC_POOLS_CACHE = {"at": 0.0, "v": None}


def location_pools():
    """Filter options for the top-bar path selector (catalog → schema →
    table): the locations of tables the session may already see under the
    domain grant (the grant is the ceiling — the location filter can only
    narrow). locmap (table → catalog/schema) drives the client-side cascade
    in the panel. 30s TTL cache."""
    now = time.time()
    if _LOC_POOLS_CACHE["v"] is None or now - _LOC_POOLS_CACHE["at"] > 30:
        cats, schemas, tables, locmap = set(), set(), set(), []
        for r in registered_visible(fetch_registered_tables()):
            c = r.get("catalog_name") or cur_catalog()
            s = r.get("schema_name") or SCHEMA
            tables.add(r["table_name"])
            locmap.append({"t": r["table_name"], "c": c, "s": s})
            cats.add(c)
            schemas.add(s)
        _LOC_POOLS_CACHE.update({"at": now,
                                 "v": (sorted(cats), sorted(schemas),
                                       sorted(tables), locmap)})
    return _LOC_POOLS_CACHE["v"]


def location_scope(names):
    """Narrows a set of table names by the path chip selection (catalog →
    schema → table); no selection at any stage means all. Unregistered names
    fall back to the DQCC default
    (cur_catalog(), SCHEMA) — same resolution the rule engine uses."""
    cats = session.get("sel_catalogs") or None
    schemas = session.get("sel_schemas") or None
    tabs = session.get("sel_tables") or None
    if not cats and not schemas and not tabs:
        return set(names)
    loc = _registered_locations()
    out = set()
    for n in names:
        if tabs and n not in tabs:
            continue
        c, s = loc.get(n) or (cur_catalog(), SCHEMA)
        if cats and c not in cats:
            continue
        if schemas and s not in schemas:
            continue
        out.add(n)
    return out


@app.before_request
def login_gate():
    # Native Databricks Apps authentication: the platform has already
    # authenticated the user (forwarded identity headers). /login resolves
    # that identity's DQCC grant and establishes the session — there is no
    # in-app login page. Only static assets bypass the gate.
    if request.endpoint in ("login", "static"):
        return
    if "role" not in session or "user" not in session:
        return redirect("/login")
    user = (session.get("user") or "").lower()
    if user and user in inactive_emails():
        session.clear()  # deactivated mid-session — re-run the grant check
        return redirect("/login")


@app.errorhandler(403)
def forbidden(_e):
    return render_template("forbidden.html", current_role=session.get("role")), 403


@app.route("/login", methods=["GET"])
def login():
    """Native Databricks Apps authentication — no in-app login page.

    The platform has already authenticated the user; identity arrives in the
    forwarded headers (X-Forwarded-Email / X-Forwarded-Preferred-Username).
    This route resolves that identity's DQCC grant and, when one exists,
    creates the session directly from it — role, name and authorized domains
    come from the app_users grant, never from a form — then sends the user
    straight to the Dashboard.

    Unregistered and deactivated identities get a blocked page instead:
      * no role or domain is ever auto-granted (the former workspace-admin
        auto Platform Admin grant is removed — access requires an explicit
        grant from a Platform Admin under Settings → Users);
      * activation status is preserved — a deactivated row stays blocked
        until an admin reactivates it.
    The blocked page returns HTTP 200 so the platform healthcheck keeps the
    app RUNNING while unauthorized humans see only the notice."""
    email, username = current_identity()
    if email == "unknown@user":
        return render_template("blocked.html", title="Sign-in required",
                               message="DQCC could not identify your Databricks identity. Open the app from its Databricks Apps URL while signed in to the workspace.")
    ensure_app_users_columns()
    try:
        urow = fetch_user_row(email)
    except Exception:
        urow = None
    if urow and urow["status"] != "active":
        return render_template("blocked.html", title="Access deactivated",
                               message="Your DQCC access is currently deactivated — contact a Platform Admin (Settings → Manage Users) to reactivate it.")
    granted, granted_domain = fetch_grant(email)
    if not granted:
        return render_template("blocked.html", title="Access pending",
                               message="Your Databricks identity is not registered in DQCC. Request access from a Platform Admin — no role or domain is granted automatically.")
    session.clear()  # fixation guard: start from a clean session
    session["user"] = email
    # display name: the app_users row (set by an admin) wins; otherwise the
    # Databricks forwarded preferred username
    session["user_name"] = (urow and urow["user_name"]) or username
    session["role"] = granted
    session["catalog"] = CATALOG
    # assigned domains from the grant scope ANY role; 'all' is unrestricted
    session["domain"] = granted_domain or "all"
    session["sel_domains"] = None  # chip filter starts at All authorized domains
    session["sel_catalogs"] = None  # catalog/schema chips start at All
    session["sel_schemas"] = None
    session["sel_tables"] = None  # path chips start at All (catalog → schema → table)
    return redirect("/")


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
    return render_template("users.html", users=users, roles=ROLES, domains=all_domains(),
                           matrix=role_matrix(), fragment=bool(request.args.get("fragment")))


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
        # Phase 1: User Management is a dedicated page (Settings icon) —
        # both the page form and any legacy workspace post land back on it.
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


def eligible_assignees(table):
    """Real, active user accounts that may own an issue for this table: the
    account's domain grant must cover the table's domain ('all' covers
    everything). Read-only; used to populate the Assigned To dropdown in the
    dashboard issues table and to validate assignment posts (PRD §13 —
    accountability). Existing permissions and domain restrictions are the
    source of truth; this never grants anything."""
    try:
        ensure_app_users_columns()
        doms = table_domain_map().get(table) or set()
        rows = _active_users()
    except Exception:
        return []
    out = []
    for email, name, role, grant in rows:
        g = str(grant or "").strip().lower()
        toks = None if g == "all" else {t.strip() for t in str(grant or "").split(",") if t.strip()}
        if toks is None or not doms or (toks & doms):
            out.append({"email": email,
                        "name": (name or "").strip() or email,
                        "role": role,
                        "label": (name or "").strip() or email})
    return out


@app.route("/")
def dashboard():
    # top-nav domain selection (session-persisted; the grant is the ceiling).
    # Legacy ?domains= links still work; the top bar posts to /domains.
    granted_dom = (session.get("domain") or "all").strip()
    assigned = None if granted_dom.lower() == "all" else [d.strip() for d in granted_dom.split(",") if d.strip()]
    pool = assigned if assigned is not None else all_domains()
    raw = request.args.get("domains")
    if raw is not None:
        if raw == "__all__":
            session["sel_domains"] = None
        else:
            poolset = set(pool)
            session["sel_domains"] = [p.strip() for p in raw.split(",") if p.strip() in poolset]
    sel = session.get("sel_domains")

    _dom = allowed_domain()
    _tdoms = table_domain_map()
    _mons = fetch_monitors()
    # top-bar catalog/schema selection narrows the same sets further (None
    # selection = all); scope covers monitored AND registered-but-not-yet-
    # monitored tables so the hierarchy list stays complete.
    reg = fetch_registered_tables()
    _loc = location_scope({m["table_name"] for m in _mons}
                          | {r["table_name"] for r in reg})
    all_monitors = [m for m in _mons
                    if m["table_name"] in _loc
                    and (_dom is None or m["table_name"] in _dom
                         or bool(_tdoms.get(m["table_name"]) and _tdoms[m["table_name"]] & _dom))]
    # Step 6: only deployed monitors on enabled registered tables participate
    # in scoring (the execution path applies the same filter).
    _disabled = _disabled_tables()
    deployed = [m for m in all_monitors
                if m["status"] == "deployed" and m["table_name"] not in _disabled]
    results = latest_results()
    overall = compute_scores(deployed, results)
    # donut distribution of the latest run (PRD §11: pass/warning/fail/not-run)
    _tot = sum(overall["counts"].values())
    donut = ({k: round(v * 100 / _tot, 1) for k, v in overall["counts"].items()}
             if _tot else {k: 0.0 for k in overall["counts"]})

    # Registered tables are the hierarchy source of truth (PRD §8): a table
    # with no monitors yet shows as Not yet scored — never 0%.
    reg_visible = [r for r in registered_visible(reg) if r["table_name"] in _loc]
    reg_by_name = {r["table_name"]: r for r in reg_visible}
    tables = sorted(set(reg_by_name) |
                    set(visible_tables({m["table_name"] for m in all_monitors})))
    # evaluated = visible tables with at least one recorded latest result
    _ev = {m["table_name"] for m in deployed if results.get(m["monitor_id"])}
    evaluated_n = sum(1 for t in tables if t in _ev)
    not_evaluated_n = len(tables) - evaluated_n
    # Persistent issue lifecycle (PRD §13/§14): "Issues Requiring Attention" is
    # sourced from quality_issues — statuses, assignees and reopens persist
    # across runs. Execution errors never appear here.
    sync_issues()
    mon_by_id = {m["monitor_id"]: m for m in all_monitors}
    alerts = []
    for i in sorted(fetch_issues().values(), key=lambda x: str(x["detected_at"] or ""), reverse=True):
        if i["status"] not in OPEN_ISSUE_STATUSES:
            continue
        if _dom is not None and i["table_name"] not in _dom \
                and not (_tdoms.get(i["table_name"]) or set()) & _dom:
            continue
        m = mon_by_id.get(i["monitor_id"])
        if not m or m["status"] != "deployed":
            continue
        r = results.get(i["monitor_id"]) or {}
        w = m.get("weight") or 5
        alerts.append({"monitor_id": i["monitor_id"], "table": i["table_name"],
                       "metric": m["metric"], "column": i["column_name"] or "",
                       "severity": i["severity"],
                       "observed": r.get("observed_value"),
                       "threshold": m["threshold"],
                       "observed_disp": fmt_observed(m["metric"], r.get("observed_value")),
                       "threshold_disp": fmt_observed(m["metric"], m["threshold"]),
                       "summary": i["summary"],
                       "priority": ("High" if w >= 15 else "Medium" if w >= 8 else "Low"),
                       "weight": w,
                       "state": i["status"],
                       "assigned_to": i["assigned_to"] or "",
                       "detected_at": i["detected_at"],
                       "detected_ago": ago_str(i["detected_at"]) if i["detected_at"] else None,
                       "state_at": i["updated_at"]})
    order = {"CRITICAL": 0, "WARNING": 1, "INFO": 2}
    state_order = {"Open": 0, "Assigned": 1, "In Progress": 1, "Pending Revalidation": 2}
    alerts.sort(key=lambda a: (order[a["severity"]], state_order.get(a["state"], 0)))

    # Issue accountability (assignees) now lives on the issues page and
    # Monitor Configuration — the alerts table moved off the dashboard.

    cutoff = (datetime.now(timezone.utc) - timedelta(hours=24)).strftime("%Y-%m-%d %H:%M:%S")
    vis_list = ",".join(f"'{esc(t)}'" for t in tables) or "''"
    checks_24h = int((q(f"SELECT COUNT(*) AS n FROM {cur_catalog()}.dqcc_results.monitor_results "
                        f"WHERE executed_at >= '{cutoff}' AND table_name IN ({vis_list})")
                     or [["0"]])[0][0] or 0)

    # domain-filtered history: only runs of currently visible tables count
    runs = run_history(tables=set(tables))
    week_cut = (datetime.now(timezone.utc) - timedelta(days=7)).strftime("%Y-%m-%d %H:%M:%S")
    week = [r["score"] for r in runs if r["executed_at"] >= week_cut and r["score"] is not None]
    week_avg = round(sum(week) / len(week), 1) if week else None

    # DQ score difference vs the previous comparable (domain-scoped) execution
    _scored = [r["score"] for r in runs if r["score"] is not None]
    score_prev = _scored[-2] if len(_scored) >= 2 else None
    score_diff = (round(overall["score"] - score_prev, 1)
                  if overall["score"] is not None and score_prev is not None else None)

    fresh = {}
    for m in deployed:
        if m["metric"] == "freshness":
            r = results.get(m["monitor_id"])
            if r and r["observed_value"] is not None:
                d = int(r["observed_value"])
                cur = fresh.get(m["table_name"])
                fresh[m["table_name"]] = d if cur is None else min(cur, d)
    fresh_ok = all(v <= FRESHNESS_SLA_DAYS for v in fresh.values()) if fresh else None
    # Freshness SLA as a percentage over evaluated (available) freshness
    # results only — N/A when no eligible result exists (fresh is empty).
    fresh_within = [t for t, d in fresh.items() if d <= FRESHNESS_SLA_DAYS]
    fresh_pct = round(100 * len(fresh_within) / len(fresh), 1) if fresh else None

    # Trend chart: per-run overall score (run-id basis, oldest first) — each
    # point is one execution's real score, so partial runs no longer hide
    # inside a daily average and the last point always matches the donut.
    chart = [{"day": str(r["executed_at"])[:10], "time": str(r["executed_at"])[11:16], "score": r["score"]}
             for r in runs if r["score"] is not None and r["executed_at"]][-14:]

    return render_template("dashboard.html", overall=overall, tables=tables,
                           alerts=alerts, checks_24h=checks_24h,
                           week_avg=week_avg, fresh=fresh,
                           fresh_ok=fresh_ok, sla_days=FRESHNESS_SLA_DAYS,
                           fresh_pct=fresh_pct, fresh_within=fresh_within,
                           evaluated_n=evaluated_n, not_evaluated_n=not_evaluated_n,
                           score_diff=score_diff,
                           latest_run_at=max((r["executed_at"] for r in results.values()), default=None),
                           chart=chart, donut=donut, sel=sel)


@app.route("/run-all", methods=["POST"])
def run_all():
    require_rank(3)  # DQCC_05 / URS matrix: Data Ops+ runs checks (steward cannot)
    with _RUN_LOCK:
        if _RUN_STATE.get("state") == "running":  # duplicate-run guard (Step 6)
            _msg = "a check run is already in progress — wait for it to finish before starting another"
            if _wants_json():
                return jsonify({"error": _msg, "run_id": _RUN_STATE.get("run_id")}), 409
            return redirect(f"/?error={quote(_msg)}")
        mons = _eligible_monitors()
        run_id = uuid.uuid4().hex[:12]
        started_ts = time.time()
        _RUN_STATE.clear()
        _RUN_STATE.update({"state": "running", "run_id": run_id, "started_at": now_str(),
                           "started_ts": started_ts, "total": len(mons),
                           "completed": 0, "current_table": None})
    threading.Thread(target=_execute_run_all, args=(run_id, started_ts, mons, cur_catalog()),
                     daemon=True).start()
    if _wants_json():
        return jsonify({"run_id": run_id, "total": len(mons), "state": "running"}), 202
    return redirect(f"/?ran={run_id}")  # no-JS fallback: run finishes in background


@app.route("/run-status")
def run_status():
    """Live progress for the running/last Run All Checks execution. Every value
    comes from the actual backend run; state=unknown means no run record exists
    in this process (restart), so the UI shows an indeterminate bar with
    elapsed time instead of invented progress."""
    require_rank(3)
    snap = _run_state()
    rid = (request.args.get("run_id") or "").strip()
    if not snap:
        return jsonify({"state": "unknown", "run_id": rid})
    if rid and snap.get("run_id") != rid:
        return jsonify({"state": "unknown", "run_id": rid})
    out = {"state": snap.get("state"), "run_id": snap.get("run_id"),
           "started_at": snap.get("started_at"), "total": snap.get("total"),
           "completed": snap.get("completed"), "current_table": snap.get("current_table"),
           "error": snap.get("error")}
    if snap.get("state") == "running":
        out["elapsed_s"] = round(time.time() - (snap.get("started_ts") or time.time()), 1)
    if snap.get("state") == "completed":
        out["stats"] = snap.get("stats")
        out["duration_s"] = snap.get("duration_s")
        out["finished_at"] = snap.get("finished_at")  # real completion time, when recorded
    return jsonify(out)


def _safe_back():
    """Redirect target for nav-bar posts: same-site relative paths only."""
    back = request.form.get("back") or "/"
    if not back.startswith("/") or back.startswith("//") or "\r" in back or "\n" in back:
        back = "/"
    return back


@app.route("/domains", methods=["POST"])
def set_domains():
    """Top-nav domain multi-select (PRD §4): persists across pages; the grant
    is the ceiling — selections outside it are ignored. Display filter only:
    it never registers tables or changes monitor configuration."""
    granted = (session.get("domain") or "all").strip()
    pool = (set(all_domains()) if granted.lower() == "all"
            else {d.strip() for d in granted.split(",") if d.strip()})
    # the chip selector posts a single comma-joined value; explode it, and
    # normalize the chipsel 'all' token to '__all__' (All authorized domains)
    chosen = [p for raw in request.form.getlist("dom")
              for p in str(raw).split(",") if p.strip()]
    if "all" in chosen:
        chosen = [c if c != "all" else "__all__" for c in chosen]
    if not chosen or "__all__" in chosen:
        session["sel_domains"] = None  # All authorized domains
    else:
        valid = [d for d in chosen if d in pool]
        session["sel_domains"] = valid or None
    # catalog / schema chips post from the same panel (comma-joined values,
    # 'all'/'__all__' = no location filter). Validated against the locations
    # of tables the grant already allows — never arbitrary identifiers.
    cat_pool, sch_pool, tbl_pool, _locmap = location_pools()
    for field, pool_vals, key in (("cat", cat_pool, "sel_catalogs"),
                                 ("sch", sch_pool, "sel_schemas"),
                                 ("tbl", tbl_pool, "sel_tables")):
        picked = [p for raw in request.form.getlist(field)
                  for p in str(raw).split(",") if p.strip()]
        if not picked or any(c in ("all", "__all__") for c in picked):
            session[key] = None
        else:
            session[key] = [v for v in picked if v in pool_vals] or None
    return redirect(_safe_back())


@app.route("/sync", methods=["POST"])
def sync_now():
    """Sync Now (PRD §4): refreshes cached discovery, registration, domain and
    header data. It NEVER triggers check execution — runs stay on demand or
    scheduled through the pipeline."""
    _DISCOVERY_CATALOGS_CACHE["at"] = 0.0
    _REG_LOC_CACHE.update({"at": 0.0, "map": None})
    _ALL_DOMAINS_CACHE.update({"at": 0.0, "v": None})
    _HEADER_CACHE.update({"at": 0.0, "last": None, "sched": 0})
    _LAST_SYNC["ts"] = now_str()
    back = _safe_back()
    sep = "&" if "?" in back else "?"
    return redirect(back + sep + "synced=1")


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


@app.route("/issues")
def issues_page():
    """Active Issues (PRD §14): persistent lifecycle view with filters.
    Domain visibility follows the same grant/selection rules as everywhere."""
    sync_issues()
    dom = allowed_domain()
    dom_map = table_domain_map()
    _tabs = session.get("sel_tables") or None  # top-bar path: table stage
    f_table = (request.args.get("table") or "").strip()
    f_sev = (request.args.get("severity") or "").strip()
    f_status = (request.args.get("status") or "").strip()
    f_assignee = (request.args.get("assignee") or "").strip()
    # catalog/schema filters (same registered-location resolution as the
    # rule engine; options list only what this session may see)
    f_cat = (request.args.get("catalog") or "").strip()
    f_sch = (request.args.get("schema") or "").strip()
    _locmap = _registered_locations()
    mons = {m["monitor_id"]: m for m in fetch_monitors()}
    all_issues = sorted(fetch_issues().values(), key=lambda x: str(x["detected_at"] or ""), reverse=True)
    passing_map = _latest_result_statuses([i["monitor_id"] for i in all_issues])
    rows = []
    tables_seen, assignees_seen, catalogs_seen, schemas_seen = set(), set(), set(), set()
    for i in all_issues:
        if dom is not None and i["table_name"] not in dom \
                and not (dom_map.get(i["table_name"]) or set()) & dom:
            continue
        if _tabs and i["table_name"] not in _tabs:
            continue  # top-bar path: table stage narrows the list
        # filter dropdowns list only what this session is allowed to see —
        # table and assignee names from inaccessible domains must not leak
        tables_seen.add(i["table_name"])
        _iloc = _locmap.get(i["table_name"]) or (cur_catalog(), SCHEMA)
        catalogs_seen.add(_iloc[0])
        schemas_seen.add(_iloc[1])
        if i["assigned_to"]:
            assignees_seen.add(i["assigned_to"])
        if f_status != "__all__" and (f_status or "active") != "active" and i["status"] != f_status:
            continue
        if f_status != "__all__" and not f_status and i["status"] == "Resolved":
            continue  # default view: active (non-resolved) issues only
        if f_table and i["table_name"] != f_table:
            continue
        if f_sev and i["severity"] != f_sev:
            continue
        if f_cat and _iloc[0] != f_cat:
            continue
        if f_sch and _iloc[1] != f_sch:
            continue
        if f_assignee and (i["assigned_to"] or "").lower() != f_assignee.lower():
            continue
        m = mons.get(i["monitor_id"])
        # Dashboard parity: the DEFAULT (active) view counts the same issues
        # the dashboard counts — a removed monitor's stale issue is not an
        # open alert. The record is preserved and stays reachable under an
        # explicit status filter or All statuses (audit view).
        if m is None or (not f_status and m["status"] != "deployed"):
            continue
        w = m.get("weight") or 5
        rows.append({"monitor_id": i["monitor_id"], "table": i["table_name"],
                    "metric": m["metric"], "metric_label": metric_label(m["metric"]),
                    "column": i["column_name"] or "", "severity": i["severity"],
                    "summary": i["summary"], "status": i["status"],
                    "assigned_to": i["assigned_to"] or "",
                    "detected_ago": ago_str(i["detected_at"]) if i["detected_at"] else "—",
                    "detected_at": i["detected_at"], "last_fail_at": i["last_fail_at"],
                    "reopened_count": i["reopened_count"],
                    "fail_count": i["fail_count"],
                    "priority": ("High" if w >= 15 else "Medium" if w >= 8 else "Low"),
                    "passing_now": passing_map.get(i["monitor_id"]) == "pass"})
    sev_order = {"CRITICAL": 0, "WARNING": 1, "INFO": 2}
    st_order = {s: n for n, s in enumerate(ISSUE_STATUSES)}
    rows.sort(key=lambda x: (sev_order.get(x["severity"], 9), st_order.get(x["status"], 9)))
    assignees_map = {}
    try:  # eligible active users per table for the searchable Assigned To selector
        for t in tables_seen:
            assignees_map[t] = eligible_assignees(t)
    except Exception:
        pass
    try:  # employee display names for assignees — the email remains the
        # stored identity everywhere; this is display-only
        user_names = {u[0]: (u[1] or u[0]) for u in _active_users()}
    except Exception:
        user_names = {}
    return render_template("issues.html", rows=rows, issue_statuses=ISSUE_STATUSES,
                           tables_seen=sorted(tables_seen), assignees_seen=sorted(assignees_seen),
                           user_names=user_names,
                           assignees_map=assignees_map,
                           f_table=f_table, f_sev=f_sev, f_status=f_status, f_assignee=f_assignee,
                           f_cat=f_cat, f_sch=f_sch,
                           catalogs_seen=sorted(catalogs_seen), schemas_seen=sorted(schemas_seen),
                           msg=request.args.get("msg"), error=request.args.get("error"))


@app.route("/issues/<monitor_id>/state", methods=["POST"])
def set_issue_state(monitor_id):
    """Manual issue lifecycle (PRD §13): Data Steward+ may ASSIGN an issue
    (their authorized domains still apply via require_table_visible); status
    transitions need Data Ops+. Resolved is revalidation-gated — only allowed
    when the check currently passes. Every change is recorded in issue_history."""
    require_rank(2)
    m = next((x for x in fetch_monitors() if x["monitor_id"] == monitor_id), None)
    if not m:
        abort(404)
    require_table_visible(m["table_name"])  # steward domain scoping still applies
    ensure_issue_support()
    issue = fetch_issues().get(monitor_id)
    if not issue:
        if request.form.get("from") == "workspace":
            return redirect(f"/monitors?error={quote('no issue exists for this monitor yet — it has not failed')}")
        return redirect(f"/issues?error={quote('no issue exists for this monitor yet — it has not failed')}")
    status = (request.form.get("status") or "").strip()
    assigned_to = (request.form.get("assigned_to") or "").strip()
    note = (request.form.get("note") or "").strip()
    if status not in ISSUE_STATUSES:
        if request.form.get("from") == "workspace":
            return redirect(f"/monitors?error={quote('invalid status')}")
        return redirect(f"/issues?error={quote('invalid status')}")
    # Stewards may assign but not change status (assignment permission tiering)
    if status != issue["status"] and role_rank(session.get("role")) < 3:
        _msg = "issue status changes require Data Ops or above — stewards may only assign"
        if request.form.get("from") == "workspace":
            return redirect(f"/monitors?error={quote(_msg)}")
        return redirect(f"/issues?error={quote(_msg)}")
    if status == "Resolved" and _latest_result_status(monitor_id) != "pass":
        if request.form.get("from") == "workspace":
            return redirect(f"/monitors?error={quote('cannot resolve: the check has not passed since the failure (revalidation required)')}")
        return redirect(f"/issues?error={quote('cannot resolve: the check has not passed since the failure (revalidation required)')}")
    # Accountability guard: a transition to Assigned requires someone to own
    # it — either a newly chosen assignee (validated below) or the assignee
    # already on record. Existing rows are never rewritten by this guard.
    if status == "Assigned" and not assigned_to and not (issue.get("assigned_to") or ""):
        _msg = "an Assigned issue must have a valid assignee — choose one in the Assigned To field"
        if request.form.get("from") == "workspace":
            return redirect(f"/monitors?error={quote(_msg)}")
        return redirect(f"/issues?error={quote(_msg)}")
    # Assignment accountability: an assignee must be a real, active account
    # whose domain grant covers the table. A no-change post (same assignee as
    # stored) passes untouched; history is still recorded by _issue_history.
    if assigned_to and assigned_to != (issue.get("assigned_to") or "") \
            and not any(u["email"] == assigned_to for u in eligible_assignees(m["table_name"])):
        _msg = f"assignee {assigned_to} is not an active user eligible for this table's domain"
        if request.form.get("from") == "workspace":
            return redirect(f"/monitors?error={quote(_msg)}")
        return redirect(f"/issues?error={quote(_msg)}")
    now = now_str()
    upd = (f"status = '{esc(status)}', updated_at = '{now}', "
           f"updated_by = '{esc(session.get('user') or '')}'")
    upd += f", resolved_at = '{now}'" if status == "Resolved" else ", resolved_at = NULL"
    if assigned_to:
        upd += f", assigned_to = '{esc(assigned_to)}'"
    q(f"UPDATE {issues_table()} SET {upd} WHERE monitor_id = '{esc(monitor_id)}'")
    _issue_history(monitor_id, issue["status"], status, session.get("user") or "",
                   note or "manual update")
    if request.form.get("from") == "workspace":
        return redirect(f"/monitors?msg={quote(f'{monitor_id}: {status}')}")
    return redirect(f"/issues?msg={quote(f'{monitor_id}: {status}')}")


@app.route("/api/catalogs")
def api_catalogs():
    require_author()  # discovery is an authoring capability (PRD §6/§25)
    return jsonify({"catalogs": discover_catalogs()})


@app.route("/api/schemas")
def api_schemas():
    require_author()
    try:
        return jsonify({"schemas": discover_schemas(request.args.get("catalog", ""))})
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.route("/api/tables")
def api_tables():
    require_author()
    catalog, schema = request.args.get("catalog", ""), request.args.get("schema", "")
    try:
        names = discover_tables(catalog, schema)
        reg = {(r.get("catalog_name"), r.get("schema_name"), r["table_name"])
               for r in fetch_registered_tables(True)}
        return jsonify({"tables": names,
                        "registered": [n for n in names if (catalog, schema, n) in reg]})
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.route("/api/columns")
def api_columns():
    require_author()
    try:
        return jsonify({"columns": discover_columns(
            request.args.get("catalog", ""), request.args.get("schema", ""),
            request.args.get("table", ""))})
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400


@app.route("/tables/register", methods=["POST"])
def register_tables():
    """Explicit registration of discovered tables (PRD §7): author roles only;
    duplicate fully-qualified identities rejected; SP read access verified;
    domain scoping enforced for grant-limited authors. Registration only writes
    table_settings — it never creates monitors or triggers execution."""
    require_author()
    try:
        catalog = ident(request.form.get("catalog", "").strip())
        schema = ident(request.form.get("schema", "").strip())
        names = [ident(t.strip()) for t in request.form.getlist("tables") if t.strip()]
        if not names:
            raise ValueError("select at least one table to register")
        domain = ident(request.form.get("domain", "").strip())
        purpose = request.form.get("purpose", "").strip()[:500]
        owner = request.form.get("owner", "").strip()[:200]
        # load_type: optional reference metadata. The registration form no
        # longer collects it (Add Table is a 4-step workflow: catalog, schema,
        # table, tags); no execution path reads it — build_sql/run_checks and
        # the SDP pipeline ignore it. The column and existing values are kept
        # for backward compatibility, and API callers may still send it.
        load_type = request.form.get("load_type", "").strip()
        if load_type and load_type not in LOAD_TYPES:
            raise ValueError("load type must be incremental, full or static")
        grain = request.form.get("grain", "").strip()[:500]
        granted = allowed_domain()
        if granted is not None and domain not in granted:
            raise ValueError(f"domain '{domain}' is outside your authorized domains")
        ensure_table_settings_extended()
        by_name = {r["table_name"]: r for r in fetch_registered_tables(True)}
        for n in names:
            r = by_name.get(n)
            if not r:
                continue
            if (r.get("catalog_name"), r.get("schema_name")) == (catalog, schema):
                raise ValueError(f"already registered: {n}")
            raise ValueError(f"table name '{n}' is already registered under "
                             f"{r.get('catalog_name')}.{r.get('schema_name')} — table names must "
                             f"stay unique so checks, results and scores remain unambiguous")
        unreadable, first_err = [], ""
        for n in names:
            ok, err = table_readable(catalog, schema, n)
            if not ok:
                unreadable.append(n)
                first_err = first_err or err
        if unreadable:
            raise ValueError("the app cannot read " + ", ".join(sorted(unreadable)) +
                             " — ask a Platform Admin to GRANT SELECT on them to the app principal" +
                             (f" ({first_err})" if first_err else ""))
        now = now_str()
        actor = session.get("user") or "unknown"
        load_val = f"'{esc(load_type)}'" if load_type else "NULL"  # absent → NULL
        for n in names:
            q(f"INSERT INTO {SETTINGS_TABLE} (table_name, catalog_name, schema_name, domain, "
              f"purpose, owner, load_type, grain, enabled, registered_by, registered_at, updated_at) "
              f"VALUES ('{esc(n)}', '{esc(catalog)}', '{esc(schema)}', '{esc(domain)}', "
              f"'{esc(purpose)}', '{esc(owner)}', {load_val}, '{esc(grain)}', "
              f"true, '{esc(actor)}', '{now}', '{now}')")
        _REG_LOC_CACHE["at"] = 0.0  # the engine resolves the new locations immediately
        return redirect(f"/monitors?registered={quote(f'{len(names)} table(s) from {catalog}.{schema}')}")
    except Exception as exc:
        return redirect(f"/discover?error={quote(str(exc)[:300])}")


@app.route("/monitors")
def monitors_page():
    """Monitor Configuration page (PRD §8): the monitored-tables tree and the
    run-history score trend, moved off the dashboard. Same domain scoping and
    role visibility as the rest of the workspace."""
    _dom = allowed_domain()
    _tdoms = table_domain_map()
    # same staged top-bar filters as the dashboard: domain grant first, then
    # the catalog/schema chip selection narrows the monitored set.
    _mons = fetch_monitors()
    _reg0 = fetch_registered_tables()
    _loc = location_scope({m["table_name"] for m in _mons}
                          | {r["table_name"] for r in _reg0})
    all_monitors = [m for m in _mons
                    if m["table_name"] in _loc
                    and (_dom is None or m["table_name"] in _dom
                         or bool(_tdoms.get(m["table_name"]) and _tdoms[m["table_name"]] & _dom))]
    _disabled = _disabled_tables()
    deployed = [m for m in all_monitors
                if m["status"] == "deployed" and m["table_name"] not in _disabled]
    results = latest_results()
    reg = fetch_registered_tables()
    reg_visible = [r for r in registered_visible(reg) if r["table_name"] in _loc]
    reg_by_name = {r["table_name"]: r for r in reg_visible}
    # disabled tables stay visible in the tree (flagged) instead of hidden
    reg_all = fetch_registered_tables(True)
    disabled_visible = {r["table_name"] for r in reg_all
                        if (r.get("enabled") is False or str(r.get("enabled")).lower() == "false")
                        and (_dom is None or r["table_name"] in _dom
                             or bool(r.get("domain") and r["domain"] in _dom)
                             or bool(r.get("schema_name") and r["schema_name"] in _dom))}
    tables = sorted(set(reg_by_name) |
                    set(visible_tables({m["table_name"] for m in all_monitors}))
                    | disabled_visible)
    per_table = {}
    for t in tables:
        per_table[t] = compute_scores([m for m in deployed if m["table_name"] == t], results)

    fresh = {}
    for m in deployed:
        if m["metric"] == "freshness":
            r = results.get(m["monitor_id"])
            if r and r["observed_value"] is not None:
                d = int(r["observed_value"])
                cur = fresh.get(m["table_name"])
                fresh[m["table_name"]] = d if cur is None else min(cur, d)

    # per-table last-run timestamps for the tree (wireframe: "last run 4 min ago")
    last_run = {}
    for m in deployed:
        r = results.get(m["monitor_id"])
        if r and r.get("executed_at"):
            t = m["table_name"]
            if t not in last_run or str(r["executed_at"]) > str(last_run[t]):
                last_run[t] = r["executed_at"]
    last_ago = {t: ago_str(ts) for t, ts in last_run.items()}

    # Monitored-objects hierarchy (PRD §8): catalog → schema → registered
    # tables, with per-level AGGREGATED weighted scores (earned/eligible —
    # never an average of table scores). Legacy monitor tables without
    # registration stay visible under the DQCC catalog/schema.

    def _agg(names):
        tot = sum(int(per_table[t].get("total_weight") or 0) for t in names if t in per_table)
        ear = sum(float(per_table[t].get("earned_weight") or 0) for t in names if t in per_table)
        fails = sum(int(per_table[t]["counts"].get("fail", 0)) for t in names if t in per_table)
        fresh_vals = [fresh[t] for t in names if t in fresh]
        sla = None
        if fresh_vals:
            ok = sum(1 for v in fresh_vals if v <= FRESHNESS_SLA_DAYS)
            sla = round(ok / len(fresh_vals) * 100, 1)
        return {"tables": len(names), "score": round(ear / tot * 100, 1) if tot else None,
                "fails": fails, "sla_pct": sla}

    reg_rows = list(reg_visible)
    for t in tables:
        if t not in reg_by_name:
            reg_rows.append({"table_name": t, "catalog_name": cur_catalog(),
                             "schema_name": SCHEMA, "domain": "", "owner": "",
                             "load_type": "", "purpose": "", "grain": "",
                             "fqtn": f"{cur_catalog()}.{SCHEMA}.{t}"})
    reg_all_by_name = {r["table_name"]: r for r in reg_all}
    for idx, r in enumerate(reg_rows):
        if r["table_name"] in disabled_visible:
            real = reg_all_by_name.get(r["table_name"])
            reg_rows[idx] = {**r, **(real or {}), "disabled": True}
    by_cat = {}
    for r in reg_rows:
        cat = r.get("catalog_name") or cur_catalog()
        sch = r.get("schema_name") or SCHEMA
        by_cat.setdefault(cat, {}).setdefault(sch, []).append(r)
    tree = []
    for cat, schemas in sorted(by_cat.items()):
        sch_list = []
        for sch, rows in sorted(schemas.items()):
            names = [r["table_name"] for r in rows]
            sch_list.append({"name": sch, "rows": rows, "stats": _agg(names)})
        all_names = [r["table_name"] for s in sch_list for r in s["rows"]]
        tree.append({"name": cat, "schemas": sch_list, "stats": _agg(all_names)})

    # attached-check counts per table: deployed (attached) vs pending
    mc = {t: {"deployed": sum(1 for m in all_monitors if m["table_name"] == t
                              and m["status"] == "deployed"),
              "pending": sum(1 for m in all_monitors if m["table_name"] == t
                             and m["status"] == "pending")}
          for t in tables}
    trend = run_history(tables=set(tables))[-10:]
    return render_template("monitors.html", tree=tree, per_table=per_table, mc=mc,
                           fresh=fresh, last_ago=last_ago, sla_days=FRESHNESS_SLA_DAYS,
                           last_ats=last_run, trend=trend)


@app.route("/discover")
def discover_page():
    """Data Discovery page (PRD §6/§7): full-page discover-and-register flow
    that replaces the dashboard Add Table modal. Author-gated like the
    discovery APIs (PRD §6/§25)."""
    require_author()
    return render_template("discover.html", error=request.args.get("error"))


@app.route("/table/<table>")
def table_page(table):
    _ident_or_404(table)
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
    rc, rs = registered_location(table)
    col_rows = q(f"SELECT column_name, LOWER(data_type) FROM `{rc}`.information_schema.columns "
                 f"WHERE table_schema = '{rs}' AND table_name = '{esc(table)}' "
                 f"ORDER BY ordinal_position")
    columns = [r[0] for r in col_rows if r and r[0]]
    # column -> data type (information_schema) for type-aware form suggestions
    column_types = {r[0]: (r[1] if len(r) > 1 else "") for r in col_rows if r and r[0]}
    deployed = [m for m in monitors if m["status"] == "deployed"]
    stats = compute_scores(deployed, results)
    return render_template("table.html", table=table, monitors=monitors,
                           pending=[m for m in monitors if m["status"] == "pending"],
                           pending_edits=[m for m in monitors if m["status"] == "deployed"
                                           and m.get("pending_threshold") is not None],
                           results=results, columns=columns, column_types=column_types,
                           settings=fetch_settings(),
                           table_settings=fetch_settings(),
                           stats=stats, metrics=METRICS, severities=SEVERITIES,
                           schedules=SCHEDULES, sched_info=schedule_info(table, has_deployed=bool(deployed)),
                           fragment=bool(request.args.get("fragment")))


def _after_action(table, suffix):
    """Unified workspace: embedded fragments POST with from=workspace, so send
    those users back to the dashboard with the confirmation banner and the
    inspector auto-expanded. Direct /table/<t> pages keep the original
    behaviour (deep links and back-compat)."""
    if request.form.get("from") == "workspace":
        # suffix starts with "?" but the URL already carries ?table= — join with &
        return redirect(f"/monitors?table={quote(table)}{suffix.replace('?', '&', 1)}")
    return redirect(f"/table/{table}{suffix}")


@app.route("/table/<table>/run", methods=["POST"])
def run_table(table):
    require_rank(3)  # DQCC_05 / URS matrix: Data Ops+ runs checks
    _ident_or_404(table)
    if _run_state().get("state") == "running":  # duplicate-execution guard (Step 6)
        return _after_action(
            table, f"?error={quote('a Run All Checks execution is in progress — try again when it completes')}")
    run_id, _n = run_checks(tables=[table])
    return _after_action(table, f"?ran={run_id}")


@app.route("/table/<table>/run-monitor/<monitor_id>", methods=["POST"])
def run_monitor(table, monitor_id):
    """Run a single deployed check on demand. Same rank gate and duplicate-run
    guard as Run All Checks; pending checks are not executable until deployed."""
    require_rank(3)
    _ident_or_404(table)
    if _run_state().get("state") == "running":
        return _after_action(
            table, f"?error={quote('a Run All Checks execution is in progress — try again when it completes')}")
    if table in _disabled_tables():
        return _after_action(
            table, f"?error={quote('this table is disabled — enable it before running checks')}")
    ms = [m for m in fetch_monitors(table=table)
          if m["monitor_id"] == monitor_id and m["status"] == "deployed"]
    if not ms:
        return _after_action(
            table, f"?error={quote('check not found or not deployed — pending checks must be deployed first')}")
    run_id, _n = run_checks(tables=[table], monitors=ms)
    return _after_action(table, f"?ran={run_id}")


@app.route("/table/<table>/schedule", methods=["POST"])
def set_schedule(table):
    require_rank(3)  # DQCC_05 / URS matrix: Data Ops+ manages schedules
    _ident_or_404(table)
    schedule = request.form.get("schedule", "on-demand")
    if schedule not in SCHEDULES:
        schedule = "on-demand"
    now = now_str()
    q(f"MERGE INTO {SETTINGS_TABLE} t "
      f"USING (SELECT '{esc(table)}' AS table_name, '{esc(schedule)}' AS schedule, '{now}' AS updated_at) s "
      f"ON t.table_name = s.table_name "
      f"WHEN MATCHED THEN UPDATE SET schedule = s.schedule, updated_at = s.updated_at "
      f"WHEN NOT MATCHED THEN INSERT (table_name, schedule, updated_at) VALUES (s.table_name, s.schedule, s.updated_at)")
    return _after_action(table, f"?schedule={schedule}")


@app.route("/table/<table>/add-monitor", methods=["POST"])
def add_monitor(table):
    require_author()  # URS matrix: Data Ops must not add monitors
    _ident_or_404(table)
    require_table_visible(table)
    try:
        metric = request.form.get("metric", "")
        if metric not in METRICS:
            raise ValueError("unknown metric")
        # multi-column no-code apply (PRD §9): one pending monitor per selected
        # column, each independently validated and duplicate-checked
        if metric in ("schema_check", "row_count", "row_count_deviation"):
            columns = [""]
        else:
            columns = [ident(c) for c in request.form.getlist("columns") if c.strip()]
            legacy = request.form.get("column", "").strip()
            if legacy and not columns:
                columns = [ident(legacy)]
            if not columns:
                raise ValueError("select at least one column for this check")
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
            rc, rs = registered_location(table)
            rows = q(f"SELECT column_name, LOWER(data_type) FROM `{rc}`.information_schema.columns "
                     f"WHERE table_schema = '{rs}' AND table_name = '{esc(table)}' ORDER BY ordinal_position")
            params["expected"] = [[r[0], (r[1] or "").split("(")[0]] for r in rows]
        threshold = float(request.form.get("threshold", "0") or 0)
        custom = request.form.get("custom_weight", "").strip()
        weight = int(float(custom)) if custom else int(float(request.form.get("weight", "10")))
        if not 1 <= weight <= 50:
            raise ValueError("weight must be within 1-50 (D2 proposed)")
        severity = request.form.get("severity", "high")
        if severity not in SEVERITIES:
            raise ValueError("bad severity")
        
        # server-side type compatibility (PRD §9) against the table's real schema
        rc, rs = registered_location(table)
        col_types = {r[0]: (r[1] or "") for r in q(
            f"SELECT column_name, LOWER(data_type) FROM `{rc}`.information_schema.columns "
            f"WHERE table_schema = '{rs}' AND table_name = '{esc(table)}'")}
        if not col_types:
            raise ValueError("this table's schema is not readable — is it registered?")
        for c in columns:
            _validate_metric_column(metric, c, col_types, params)
        if metric == "referential_integrity":
            ref = params["ref_table"]
            if ref not in _registered_locations():
                raise ValueError(f"reference table '{ref}' is not registered — register it first")
            rrc, rrs = registered_location(ref)
            rcols = {r[0] for r in q(f"SELECT column_name FROM `{rrc}`.information_schema.columns "
                                     f"WHERE table_schema = '{rrs}' AND table_name = '{esc(ref)}'")}
            if params["ref_column"] not in rcols:
                raise ValueError(f"reference column '{params['ref_column']}' does not exist in {ref}")

        # duplicate-fingerprint guard (PRD §9): the identical check (table,
        # metric, column, threshold, parameters) must not be added twice
        existing = fetch_monitors(table=table)
        dup_ids = []
        for c in columns:
            for m in existing:
                if (m["metric"] == metric and (m.get("column_name") or "") == c
                        and float(m["threshold"] or 0) == threshold
                        and (m.get("params") or {}) == params):
                    dup_ids.append(m["monitor_id"])
        if dup_ids:
            raise ValueError("an identical check already exists: " + ", ".join(sorted(set(dup_ids))))

        now = now_str()
        added = []
        for c in columns:
            monitor_id = f"{table[:2]}-{metric}-{uuid.uuid4().hex[:4]}"
            cols = ", ".join(MONITOR_COLS)
            # DBSQL string literals consume backslash escapes: double them so the
            # params JSON round-trips verbatim (regexes keep \s, \d, \. intact) —
            # the same doubling build_sql applies on the read side.
            params_json = json.dumps(params).replace("\\", "\\\\")
            vals = (f"'{esc(monitor_id)}', '{esc(table)}', '{esc(metric)}', '{esc(c)}', "
                    f"{sqlval(threshold)}, {weight}, '{esc(severity)}', '{esc(params_json)}', "
                    f"'pending', '{now}', '{now}'")
            q(f"INSERT INTO {cur_catalog()}.dqcc_config.monitors ({cols}) VALUES ({vals})")
            added.append(monitor_id)
        return _after_action(table, f"?added={quote(', '.join(added))}")
    except Exception as exc:
        return _after_action(table, f"?error={quote(str(exc)[:300])}")


@app.route("/table/<table>/deploy/<monitor_id>", methods=["POST"])
def deploy_monitor(table, monitor_id):
    require_rank(4)  # FR-16 gate: Data Engineer+ only
    _ident_or_404(table)
    q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET status = 'deployed', updated_at = '{now_str()}' "
      f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'pending'")
    return _after_action(table, f"?deployed={monitor_id}")


@app.route("/table/<table>/cancel/<monitor_id>", methods=["POST"])
def cancel_monitor(table, monitor_id):
    require_rank(4)  # FR-16 gate: Data Engineer+ only
    _ident_or_404(table)
    q(f"DELETE FROM {cur_catalog()}.dqcc_config.monitors WHERE monitor_id = '{esc(monitor_id)}' AND status = 'pending'")
    return _after_action(table, f"?cancelled={monitor_id}")


@app.route("/table/<table>/remove/<monitor_id>", methods=["POST"])
def remove_monitor(table, monitor_id):
    require_rank(4)  # URS matrix: only the Data Engineer removes monitors
    _ident_or_404(table)
    # audit-friendly: flag as removed (kept, never executed) instead of deleting
    q(f"UPDATE {cur_catalog()}.dqcc_config.monitors SET status = 'removed', updated_at = '{now_str()}' "
      f"WHERE monitor_id = '{esc(monitor_id)}' AND status = 'deployed'")
    return _after_action(table, f"?removed={monitor_id}")


@app.route("/table/<table>/edit-monitor/<monitor_id>", methods=["POST"])
def edit_monitor(table, monitor_id):
    """Save threshold/weight/severity changes as a PENDING configuration.
    The deployed monitor keeps running with its active values until an
    engineer deploys the proposal (original config stays active)."""
    require_author()  # URS matrix: Data Ops cannot propose monitor edits
    _ident_or_404(table)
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
        return _after_action(table, f"?edit-saved={monitor_id}")
    except Exception as exc:
        return _after_action(table, f"?error={quote(str(exc)[:300])}")


@app.route("/table/<table>/deploy-edit/<monitor_id>", methods=["POST"])
def deploy_edit(table, monitor_id):
    """Apply the pending configuration — the existing deployment confirmation
    is the human approval gate. The DQ score recomputes only when quality
    checks next run (results carry execution-time weights)."""
    require_rank(4)  # FR-16 gate: Data Engineer+ only
    _ident_or_404(table)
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
        return _after_action(table, f"?edit-deployed={monitor_id}")
    except Exception as exc:
        return _after_action(table, f"?error={quote(str(exc)[:300])}")


@app.route("/table/<table>/discard-edit/<monitor_id>", methods=["POST"])
def discard_edit(table, monitor_id):
    """Discard the pending configuration; the active values are untouched."""
    require_author()
    _ident_or_404(table)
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
        return _after_action(table, f"?edit-discarded={monitor_id}")
    except Exception as exc:
        return _after_action(table, f"?error={quote(str(exc)[:300])}")


# ---------------- Data Quality Diagnosis (context-aware, advisory only) ------


def _cap(s, n=500):
    s = "" if s is None else str(s)
    return s if len(s) <= n else s[:n] + "…"


def _mask(v, keep=3):
    """Mask free-text sample values; numbers stay readable; emails always masked."""
    s = "" if v is None else str(v)
    if not s:
        return "(empty)"
    if re.fullmatch(r"-?\d+(\.\d+)?", s):
        return s
    if "@" in s:
        local, _, dom = s.partition("@")
        return local[:keep] + "***@" + (dom[:6] + "***" if dom else "")
    return s[:keep] + "***" if len(s) > keep + 1 else s


def _ev(title, items):
    if not items:
        items = ["(none found)"]
    return title + ":\n- " + "\n- ".join(str(i) for i in items)


def table_context_table():
    return f"{cur_catalog()}.dqcc_config.table_context"


_TABLE_CONTEXT_SEED = {
    "customers": (
        "One row per customer (customer master reference table).",
        "Reference list of customers for retail sales analysis.",
        "customer_id (natural key, expected unique)",
        "No outbound foreign keys. Referenced by sales.customer_id.",
        "customer_id must be unique: one row per customer. Whether email and phone are "
        "mandatory fields is NOT confirmed - treat unexpected nulls as needing review."),
    "products": (
        "One row per product (product master).",
        "Reference list of products for retail sales analysis.",
        "product_id (natural key, expected unique)",
        "No outbound foreign keys. Referenced by sales.product_id.",
        "product_id must be unique: one row per product. price is expected non-negative; "
        "refunds belong in sales transactions, not negative product prices."),
    "sales": (
        "One row per sales transaction line.",
        "Fact table of retail sales transactions; each transaction line references one "
        "customer and one product.",
        "transaction_id (natural key, expected unique)",
        "customer_id -> customers.customer_id, product_id -> products.product_id; both "
        "repeat legitimately across transactions.",
        "total_amount is expected to equal quantity * unit_price (tolerance 0.01). Repeated "
        "customer_id or product_id across transactions is NORMAL behaviour, not duplication. "
        "Rows with negative unit_price/total_amount (product P0013, -99.00) may be refunds - "
        "validity NOT confirmed with the business; judge as requiring review."),
}

_TABLE_CONTEXT_ENSURED = set()


def ensure_table_context():
    """Create dqcc_config.table_context idempotently and seed the POC tables.
    Seeds only when a row is missing; user edits are never overwritten."""
    cat = cur_catalog()
    if cat in _TABLE_CONTEXT_ENSURED:
        return
    # One read replaces the CREATE round trip and the three per-table seed
    # probes: an existing table seeds only names missing from the row list
    # itself, and the CREATE runs only when the table cannot be read (first
    # deployment). Seeds never overwrite user-edited rows.
    try:
        seeded = {str(r[0]) for r in q(f"SELECT table_name FROM {table_context_table()}")}
    except Exception:
        seeded = None
    if seeded is None:
        q(f"CREATE TABLE IF NOT EXISTS {table_context_table()} ("
          "table_name STRING, grain STRING, purpose STRING, pk_columns STRING, "
          "fk_notes STRING, business_rules STRING, updated_at STRING)")
        seeded = set()
    now = now_str()
    for name, (grain, purpose, pk, fk, rules) in _TABLE_CONTEXT_SEED.items():
        if name not in seeded:
            q(f"INSERT INTO {table_context_table()} VALUES ('{esc(name)}', '{esc(grain)}', "
              f"'{esc(purpose)}', '{esc(pk)}', '{esc(fk)}', '{esc(rules)}', '{now}')")
    _TABLE_CONTEXT_ENSURED.add(cat)


def fetch_table_context(table):
    """Business context row for a monitored table, or None (never guessed)."""
    ensure_table_context()
    rows = q(f"SELECT grain, purpose, pk_columns, fk_notes, business_rules "
             f"FROM {table_context_table()} WHERE table_name = '{esc(table)}' LIMIT 1")
    if not rows or not rows[0]:
        return None
    return dict(zip(["grain", "purpose", "pk_columns", "fk_notes", "business_rules"], rows[0]))


def _pk_col(m, ctx):
    """First primary-key column from context, or None."""
    pk = str((ctx or {}).get("pk_columns") or "").split(",")[0].split("(")[0].strip()
    return pk if pk and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", pk) else None


# ---------------- evidence-based dedup safety layer (deterministic) ----------------

_DIAG_WRITE_RX = re.compile(r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|TRUNCATE|GRANT|"
                            r"REVOKE|COPY|RESTORE|OPTIMIZE|VACUUM|INTO)\b", re.I)


def _diag_q(sql):
    """Read-only guard for every diagnostic query: a single SELECT/DESCRIBE is
    executed; anything else is refused before reaching the engine."""
    s = re.sub(r"\s+", " ", str(sql)).strip().rstrip(";").strip()
    if not s.upper().startswith("SELECT") and not s.upper().startswith("DESCRIBE"):
        raise RuntimeError("diagnostic query refused: only SELECT/DESCRIBE is allowed")
    if _DIAG_WRITE_RX.search(s):
        raise RuntimeError("diagnostic query refused: statement is not read-only")
    return q(s)


def _dup_role(col, typ):
    """Role of one real column (name + type) for duplicate-record comparison."""
    n, t = str(col).lower(), str(typ or "").lower()
    if re.fullmatch(r"([a-z0-9]+_)*(version|ver_no|rev|revision|seq|seq_no|sequence|is_current|"
                    r"current_flag|valid_from|valid_to|effective_from|effective_to|cdc_op|"
                    r"change_type|op_type|row_num|rn)", n):
        return "version"
    if (t.startswith("timestamp") or t.startswith("date") or n.endswith("_at") or
            n.endswith("_ts") or n.endswith("_date") or n.endswith("timestamp") or
            re.fullmatch(r"([a-z0-9]+_)*(created|updated|modified|loaded|ingested)", n)):
        return "timestamp"
    if re.search(r"source|origin|system_of_record", n):
        return "source"
    if re.search(r"batch|load_id|file_id|run_id|job_id", n):
        return "batch"
    return "business"


def _dup_column_roles(table):
    """Classify the table's REAL columns into comparison roles. Only columns
    that actually exist are reported - roles are never invented. Returns
    (ordered [(column, role)] pairs, {role: [columns]} map)."""
    rows = []
    try:
        drc, drs = registered_location(table)
        rows = _diag_q(f"SELECT column_name, LOWER(data_type) FROM `{drc}`.information_schema.columns "
                       f"WHERE table_schema = '{drs}' AND table_name = '{esc(table)}' "
                       f"ORDER BY ordinal_position")
    except Exception:
        rows = []
    if not rows:  # bounded, still read-only fallback for non-catalog objects
        rows = [(r[0], r[1] if len(r) > 1 else "") for r in _diag_q(f"DESCRIBE {fq(table)}")
                if r and r[0] and not str(r[0]).startswith("#")]
    pairs = []
    for r in rows or []:
        if not r or not r[0]:
            continue
        pairs.append((str(r[0]), _dup_role(r[0], r[1] if len(r) > 1 else "")))
    roles = {}
    for name, role in pairs:
        roles.setdefault(role, []).append(name)
    return pairs, roles


def _dup_group_facts(m, total_groups):
    """Fetch and compare ACTUAL duplicate records (bounded sample: 3 groups,
    10 records each, values masked). Read-only. Returns (facts, prompt_lines);
    facts carry the structured comparison for the deterministic safety layer."""
    facts = {"ok": True, "total_groups": int(total_groups or 0), "groups_examined": 0,
             "fully_identical": 0, "groups_differing": 0, "diff_columns": [],
             "diff_roles": {}, "roles": {}, "samples": []}
    lines = []
    try:
        pairs, roles = _dup_column_roles(m["table_name"])
        facts["roles"] = roles
        inv = [f"{r} columns: {', '.join(roles.get(r) or []) or '(none in table)'}"
               for r in ("timestamp", "version", "source", "batch")]
        lines.append("comparison columns present - " + "; ".join(inv))
        t, c = fq(m["table_name"]), ident(m["column_name"])
        keys = _diag_q(f"SELECT {c} AS k, COUNT(*) AS n FROM {t} GROUP BY {c} "
                       f"HAVING COUNT(*) > 1 ORDER BY n DESC, {c} LIMIT 3")
        facts["groups_examined"] = len(keys)
        names = [p[0] for p in pairs]
        role_of = dict(pairs)
        all_diff = set()
        for k, _n in keys:
            kv = "" if k is None else str(k)
            recs = [{n: ("" if v is None else str(v)) for n, v in zip(names, r)}
                    for r in _diag_q(f"SELECT * FROM {t} WHERE {c} = '{esc(kv)}' LIMIT 10")]
            dcols = [n for n in names if n != m["column_name"]
                     and len({rec[n] for rec in recs}) > 1]
            if dcols:
                facts["groups_differing"] += 1
                all_diff.update(dcols)
                droles = sorted({role_of.get(n, "business") for n in dcols})
                facts["samples"].append({"key": _mask(kv), "n": len(recs),
                                        "differing": dcols, "roles": droles})
                if any(r == "business" for r in droles):
                    kind = f"DIFFERS in business columns ({', '.join(dcols)})"
                elif any(r == "version" for r in droles):
                    kind = f"differs in version/history columns ({', '.join(dcols)}) - " \
                          "possible valid historical records"
                elif droles == ["timestamp"]:
                    kind = f"differs only in timestamp columns ({', '.join(dcols)})"
                else:
                    kind = f"differs in source/batch columns ({', '.join(dcols)})"
                lines.append(f"sampled duplicate group {_mask(kv)} "
                             f"({len(recs)} records compared): {kind}")
            else:
                facts["fully_identical"] += 1
                facts["samples"].append({"key": _mask(kv), "n": len(recs),
                                        "differing": [], "roles": []})
                lines.append(f"sampled duplicate group {_mask(kv)} "
                             f"({len(recs)} records compared): records are fully "
                             "identical in every column")
        facts["diff_columns"] = sorted(all_diff)
        for n in facts["diff_columns"]:
            facts["diff_roles"].setdefault(role_of.get(n, "business"), []).append(n)
        if facts["total_groups"] > facts["groups_examined"]:
            lines.append(f"sample bounded to {facts['groups_examined']} of "
                         f"{facts['total_groups']} duplicate groups")
    except Exception as exc:
        facts["ok"] = False
        facts["error"] = str(exc)[:300]
        lines.append(f"deep-dive duplicate-record comparison failed: {facts['error']}")
    return facts, lines


def _column_legitimately_repeats(col, ctx):
    """True when the REGISTERED context explicitly documents the column as a
    legitimately repeating reference (not a unique key)."""
    if not ctx or not col:
        return False
    blob = f"{ctx.get('fk_notes') or ''} {ctx.get('business_rules') or ''}"
    c = re.escape(str(col))
    return bool(re.search(rf"\b{c}\b[^.]{{0,140}}\b(repeat|normal)\w*", blob, re.I))


def _retention_rule_confirmed(ctx):
    """True only when the REGISTERED context states an explicit retention rule
    for duplicates (keep-latest / keep-single / dedupe / no history needed).
    A uniqueness statement alone is NOT a retention rule."""
    if not ctx:
        return False
    txt = str(ctx.get("business_rules") or "")
    action = re.search(r"\b(keep|retain|deduplicat\w*|dedup\w*|supersede)\b", txt, re.I)
    obj = re.search(r"\b(latest|newest|single|first|last|authoritative|source of truth)\b", txt, re.I)
    no_hist = re.search(r"no (histor\w+|snapshot)|histor\w+ (is )?not (needed|required|retained)", txt, re.I)
    return bool((action and obj) or no_hist)


def _apply_dedup_safety(m, ctx, facts, warns, ai_verdict):
    """Deterministic deduplication-safety verdict for duplicate-key monitors.
    Python rules decide; the AI suggestion is recorded for transparency but can
    NEVER override this result. Advisory only: monitor status and the DQ score
    are computed by the rule engine and are never modified here."""
    ai = str(ai_verdict or "").strip()
    out = {"ai": ai, "adjustments": [], "reasoning": [], "next_steps": "",
           "evidence": "", "classification_override": None, "klass": "warn"}
    if m["metric"] not in DEDUP_METRICS:
        return {**out, "final": "NOT_APPLICABLE",
                "reasoning": ["check does not concern duplicate keys"]}
    if ai:
        out["reasoning"].append(f"AI suggestion: {ai}")
    for w in (warns or []):
        out["reasoning"].append(f"evidence-collection warning: {w}")
    col = m.get("column_name") or ""
    pk = _pk_col(m, ctx)
    verdict, why, nxt, klass, override = "REQUIRES_VERIFICATION", [], "", "warn", None
    if not facts or not facts.get("ok"):
        why.append("insufficient evidence: the duplicate-record comparison did not "
                   "complete - a definitive REQUIRED verdict is not permitted")
        nxt = "retry the diagnosis after evidence collection succeeds"
    elif facts.get("groups_examined", 0) == 0 and facts.get("total_groups", 0) == 0:
        verdict, klass = "NOT_REQUIRED", "pass"
        why.append("no duplicate key groups exist in the current data (the recorded "
                   "observation no longer reproduces)")
    elif not ctx or not str(ctx.get("grain") or "").strip() or not str(ctx.get("pk_columns") or "").strip():
        why.append("missing business context: grain, business keys and rules are not "
                   "registered for this table - REQUIRED is not permitted without them")
        nxt = "register the table grain and business keys in table context, then re-diagnose"
    elif _column_legitimately_repeats(col, ctx):
        verdict, klass, override = "NOT_REQUIRED", "pass", "INCORRECT_MONITOR_CONFIGURATION"
        why.append(f"the registered context documents {col} as a legitimately repeating "
                   "reference - these are not redundant records and must not be removed")
        nxt = "fix or remove the uniqueness monitor: it contradicts the registered table grain"
    elif pk and col and col != pk:
        why.append(f"contradictory context: the registered unique key is '{pk}' but the "
                   f"monitor checks '{col}' - uniqueness of '{col}' is not documented")
        nxt = f"confirm with the data owner whether {col} is actually a unique key"
    elif facts["diff_roles"].get("business"):
        cols = ", ".join(facts["diff_roles"]["business"])
        why.append(f"duplicate records DIFFER in business columns ({cols}) - which record "
                   "is correct must be investigated before any removal")
        nxt = f"review the differing records ({cols}) with the data owner before deciding"
    elif facts["diff_roles"].get("version"):
        cols = ", ".join(facts["diff_roles"]["version"])
        why.append(f"duplicate records differ in version/history columns ({cols}) - they "
                   "may be valid historical versions or CDC states, not redundant records")
        nxt = "confirm whether the table keeps history before any removal decision"
    elif facts["groups_differing"] > 0:
        cols = ", ".join(facts["diff_columns"]) or "(unclassified columns)"
        if facts["diff_roles"].get("timestamp") and not facts["diff_roles"].get("source") \
                and not facts["diff_roles"].get("batch"):
            why.append(f"differences are confined to timestamp columns ({cols}) - "
                       "re-ingestion cannot be distinguished from a legitimate refresh; "
                       "timestamps alone do not justify removal")
        else:
            why.append(f"differences are confined to source/batch fields ({cols}) - "
                       "possible multi-source provenance conflict; verify before removal")
        nxt = "compare the full records and confirm the retention rule with the data owner"
    elif facts["fully_identical"] >= facts["groups_examined"] > 0:
        if _retention_rule_confirmed(ctx):
            verdict, klass = "REQUIRED", "fail"
            why.append(f"verified: all {facts['groups_examined']} sampled duplicate groups "
                       "are fully identical (redundant records) and the registered context "
                       "states an explicit retention rule")
            nxt = "proceed with deduplication exactly as the registered retention rule allows"
        else:
            why.append(f"all {facts['groups_examined']} sampled duplicate groups are fully "
                       "identical, but the registered context does NOT state a retention "
                       "rule (keep-latest / keep-single / no history) - identical rows "
                       "alone do not establish that deletion is safe")
            nxt = ("register the retention rule (e.g. keep one row per key, no historical "
                   "requirement) in table context, then re-diagnose")
    else:
        why.append("mixed evidence across sampled duplicate groups - verify the full "
                   "records with the data owner before any decision")
        nxt = "review the sampled duplicate groups with the data owner"
    out.update({"final": verdict, "klass": klass, "reasoning": out["reasoning"] + why,
                "next_steps": nxt, "classification_override": override})
    out["evidence"] = (f"actual records compared in {facts.get('groups_examined', 0)} of "
                       f"{facts.get('total_groups', 0)} duplicate groups: "
                       f"{facts.get('fully_identical', 0)} fully identical, "
                       f"{facts.get('groups_differing', 0)} differing"
                       if facts and facts.get("ok") else "evidence incomplete")
    if ai and ai != verdict:
        out["adjustments"].append(f"AI suggested {ai}; the deterministic safety layer "
                                  f"overrode it to {verdict}")
    return out


def _govern_remediation(parsed, safety):
    """Deterministic remediation governance: the safety verdict rules the AI's
    recommended actions, including the What-to-do-next section. While dedup
    removal is NOT established (REQUIRES_VERIFICATION / NOT_REQUIRED), only
    evidence-gathering, read-only validation and business-context verification
    steps may be shown — destructive actions (delete / merge / cleanup scripts)
    are stripped and recorded for transparency. The AI can never override
    this, and nothing here ever modifies source data: diagnosis stays
    read-only. Deletion/merge/cleanup becomes recommendable only when the
    verdict is REQUIRED, i.e. evidence AND an approved registered retention
    policy establish the action is appropriate."""
    if not isinstance(parsed, dict) or not isinstance(safety, dict):
        return parsed
    verdict = str(safety.get("final") or "")
    if verdict == "NOT_APPLICABLE":
        # The check does not concern duplicate keys: duplicate-removal guidance
        # is never relevant to this metric type. It is suppressed and recorded
        # for transparency; metric-relevant remediation passes through unchanged.
        dedup_only = ("duplicat", "dedup")
        acts = [str(a) for a in (parsed.get("recommended_actions") or [])]
        kept = [a for a in acts if not any(d in a.lower() for d in dedup_only)]
        if len(kept) == len(acts):
            return parsed
        out = dict(parsed)
        out["recommended_actions"] = kept
        out["suppressed_actions"] = [a for a in acts if a not in kept]
        out["remediation_governed"] = verdict
        return out
    if verdict not in ("REQUIRES_VERIFICATION", "NOT_REQUIRED"):
        return parsed
    destructive = ("delete", "remove", "merge", "cleanup", "clean up", "dedup",
                   "deduplicat", "drop", "truncate", "purge", "overwrite")
    acts = [str(a) for a in (parsed.get("recommended_actions") or [])]
    kept, suppressed = [], []
    for a in acts:
        (suppressed if any(d in a.lower() for d in destructive) else kept).append(a)
    nxt = str(safety.get("next_steps") or "").strip()
    governed = []
    if verdict == "REQUIRES_VERIFICATION":
        governed = [
            "Compare the full duplicate records across all columns (read-only) before any decision.",
            "Confirm how many duplicate groups are fully identical vs conflicting, and that the failure still reproduces.",
            "Verify expected grain and business keys with the data owner.",
        ]
    else:  # NOT_REQUIRED — the data is legitimate; the check contradicts the grain
        governed = [
            "Do not delete or merge records — the data matches the registered grain.",
            "Fix or remove the monitor so it matches the registered grain, then re-run.",
        ]
    out = dict(parsed)
    # Compact remediation UX: the governed safety steps always lead and are never
    # dropped; the deterministic next step and any surviving (non-destructive) AI
    # actions are merged in ONLY when they add a distinct instruction — similar
    # statements are consolidated instead of appended — and at most 3 steps are
    # shown. Mandatory safety conditions stay untruncated in the governed steps
    # and remediation_note; the deterministic verdict still rules the AI advice.
    def _distinct(step, seen):
        words = set(re.findall(r"[a-z0-9]+", step.lower()))
        for s in seen:
            other = set(re.findall(r"[a-z0-9]+", s.lower()))
            if words and other and len(words & other) / min(len(words), len(other)) >= 0.6:
                return False
        return True
    steps = list(governed)
    for cand in ([nxt] if nxt else []) + kept:
        if len(steps) >= 3:
            break
        if cand and _distinct(cand, steps):
            steps.append(cand)
    out["recommended_actions"] = steps
    out["remediation_governed"] = verdict
    if verdict == "REQUIRES_VERIFICATION":
        out["remediation_note"] = (
            f"{verdict}: no cleanup yet — read-only steps only below; deletion or merge "
            "becomes recommendable only after an approved retention policy, via pipeline review.")
    else:
        out["remediation_note"] = f"{verdict}: the data is legitimate — no cleanup; see steps below."
    if suppressed:
        out["suppressed_actions"] = suppressed
    return out


def collect_diagnosis_evidence(m, ctx):
    """Metric-specific, read-only evidence for one monitor (bounded queries,
    free-text sample values masked). Returns (blocks, warnings, dup_facts);
    dup_facts carries the structured duplicate-record comparison for the
    deterministic safety layer (None for non-duplicate metrics)."""
    metric = m["metric"]
    dup_facts = None
    t = fq(m["table_name"])
    c = ident(m["column_name"]) if m.get("column_name") else None
    p = m.get("params") or {}
    blocks, warns = [], []
    pk = _pk_col(m, ctx)

    if metric in ("duplicate_count", "uniqueness", "duplicate_percent"):
        row = q(f"SELECT COUNT(*), COALESCE(SUM(n - 1), 0), "
                f"COALESCE(SUM(CASE WHEN variants = n THEN n - 1 ELSE 0 END), 0), "
                f"COALESCE(SUM(CASE WHEN variants > 1 THEN 1 ELSE 0 END), 0) "
                f"FROM (SELECT {c}, COUNT(*) AS n, COUNT(DISTINCT struct(*)) AS variants "
                f"FROM {t} GROUP BY {c} HAVING COUNT(*) > 1)")
        r0 = ((row[0] if row else []) + ["0", "0", "0", "0"])[:4]
        dup_groups, excess, identical, conflicts = r0
        samples = q(f"SELECT {c} AS k, COUNT(*) AS n FROM {t} GROUP BY {c} "
                    f"HAVING COUNT(*) > 1 ORDER BY n DESC, k LIMIT 5")
        dup_facts, dup_lines = _dup_group_facts(m, dup_groups)
        blocks.append(_ev("Duplicate key analysis", [
            f"table {t}, checked column {m['column_name']}",
            f"duplicate key groups: {dup_groups}",
            f"excess records beyond one per key: {excess}",
            f"excess records that are FULLY IDENTICAL complete rows (likely re-ingestion): {identical}",
            f"groups whose same key has CONFLICTING row content: {conflicts}",
            *[f"example key {_mask(s[0])} occurs {s[1]} times" for s in samples],
            *dup_lines,
            "A key that legitimately repeats per the table grain means the monitor is "
            "wrong for this column, not the data.",
        ]))
        if str(conflicts) not in ("0", "0.0", "None"):
            warns.append("same-key rows differ in content - confirm which record is correct "
                         "before any deduplication")
        if (dup_facts.get("diff_roles") or {}).get("business"):
            warns.append("actual duplicate records differ in business columns ("
                         + ", ".join(dup_facts["diff_roles"]["business"])
                         + ") - investigate which record is correct before any removal")
    elif metric in ("null_percent", "null_count"):
        row = q(f"SELECT COUNT(CASE WHEN {c} IS NULL THEN 1 END), COUNT(*) FROM {t}")
        r0 = ((row[0] if row else []) + ["0", "0"])[:2]
        affected, total = r0
        items = [f"column {c} in {t}: {affected} null records of {total} total"]
        if ctx:
            items.append(f"registered business rules: {_cap(ctx.get('business_rules'), 300)}")
            items.append(f"whether {c} is a mandatory field is only known from the registered "
                         "context above - treat as requiring review when not stated")
        if pk:
            items += [f"example affected row (key): {s[0]}" for s in
                      q(f"SELECT {pk} FROM {t} WHERE {c} IS NULL LIMIT 3")]
        blocks.append(_ev("Null analysis", items))
    elif metric == "blank_count":
        row = q(f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND TRIM(CAST({c} AS STRING)) = '' "
                f"THEN 1 END), COUNT(*) FROM {t}")
        r0 = ((row[0] if row else []) + ["0", "0"])[:2]
        affected, total = r0
        items = [f"column {c}: {affected} non-null but empty/whitespace records of {total}"]
        if pk:
            items += [f"example affected row (key): {s[0]}" for s in
                      q(f"SELECT {pk} FROM {t} WHERE {c} IS NOT NULL AND "
                        f"TRIM(CAST({c} AS STRING)) = '' LIMIT 3")]
        blocks.append(_ev("Blank value analysis", items))
    elif metric == "format_validity":
        rx = str(p.get("regex") or "")
        rx_db = rx.replace("'", "''").replace("\\", "\\\\")  # DBSQL literal escaping (engine parity)
        invalid = q(f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND NOT {c} RLIKE '{rx_db}' "
                    f"THEN 1 END) FROM {t}")
        n_inv = invalid[0][0] if invalid else 0
        samples = q(f"SELECT {c} FROM {t} WHERE {c} IS NOT NULL AND NOT {c} RLIKE '{rx_db}' LIMIT 5")
        blocks.append(_ev("Format validity analysis", [
            f"configured pattern: {_cap(rx, 200)}",
            f"values not matching the pattern: {n_inv}",
            *[f"example violating value (masked): {_mask(s[0])}" for s in samples],
        ]))
    elif metric == "domain_validity":
        vals = ", ".join("'" + esc(v.strip()) + "'" for v in str(p.get("allowed_values", "")).split(",") if v.strip())
        n_inv = q(f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND NOT {c} IN ({vals or 'NULL'}) "
                  f"THEN 1 END) FROM {t}")[0][0]
        actuals = q(f"SELECT DISTINCT {c} FROM {t} WHERE {c} IS NOT NULL "
                    f"AND NOT {c} IN ({vals or 'NULL'}) LIMIT 10")
        blocks.append(_ev("Domain validity analysis", [
            f"allowed values: {_cap(str(p.get('allowed_values')), 300)}",
            f"records with values outside the allowed list: {n_inv}",
            *[f"actual value in the data (masked): {_mask(s[0])}" for s in actuals],
        ]))
    elif metric == "range_validity":
        conds = []
        if p.get("min") is not None:
            conds.append(f"{c} < {float(p['min'])}")
        if p.get("max") is not None:
            conds.append(f"{c} > {float(p['max'])}")
        cond = " OR ".join(conds) or "FALSE"
        row = q(f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND ({cond}) THEN 1 END), "
                f"MIN({c}), MAX({c}), MIN(CASE WHEN ({cond}) THEN {c} END) FROM {t}")
        r0 = ((row[0] if row else []) + ["0", None, None, None])[:4]
        samples = q(f"SELECT {c} FROM {t} WHERE {c} IS NOT NULL AND ({cond}) LIMIT 5")
        blocks.append(_ev("Range validity analysis", [
            f"configured bounds: min {p.get('min')}, max {p.get('max')}",
            f"violating records: {r0[0]} (column minimum {r0[1]}, maximum {r0[2]}, smallest violating value {r0[3]})",
            *[f"example violating value: {s[0]}" for s in samples],
            "Business exceptions to consider: refunds, returns, adjustments - negative values "
            "are not automatically invalid.",
        ]))
    elif metric == "consistency":
        vc = ident(p["value_col"])
        factors = " * ".join(ident(f) for f in p["factor_cols"])
        tol = float(p.get("tolerance", 0.0))
        row = q(f"SELECT COUNT(CASE WHEN {vc} IS NOT NULL AND ABS({vc} - ({factors})) > {tol} "
                f"THEN 1 END) FROM {t}")
        samples = q(f"SELECT {vc} FROM {t} WHERE {vc} IS NOT NULL AND ABS({vc} - ({factors})) "
                    f"> {tol} LIMIT 5")
        blocks.append(_ev("Consistency analysis", [
            f"rule: {vc} should equal {factors} (tolerance {tol})",
            f"violating records: {row[0][0] if row else 0}",
            *[f"example violating value: {s[0]}" for s in samples],
        ]))
    elif metric == "referential_integrity":
        ref = fq(p["ref_table"])
        rc = ident(p["ref_column"])
        orphans = q(f"SELECT COUNT(*), COUNT(DISTINCT s.{c}) FROM {t} s LEFT JOIN {ref} r "
                    f"ON s.{c} = r.{rc} WHERE s.{c} IS NOT NULL AND r.{rc} IS NULL")
        r0 = ((orphans[0] if orphans else []) + ["0", "0"])[:2]
        refk = q(f"SELECT COUNT(DISTINCT {rc}) FROM {ref}")
        n_refk = refk[0][0] if refk and refk[0] else 0
        samples = q(f"SELECT s.{c} FROM {t} s LEFT JOIN {ref} r ON s.{c} = r.{rc} "
                    f"WHERE s.{c} IS NOT NULL AND r.{rc} IS NULL LIMIT 5")
        blocks.append(_ev("Referential integrity analysis", [
            f"checked: {c} in {m['table_name']} must exist in {p['ref_table']}.{p['ref_column']}",
            f"orphan records: {r0[0]} across {r0[1]} distinct keys",
            f"reference table {p['ref_table']} currently holds {n_refk} distinct {p['ref_column']} values",
            *[f"example unmatched key: {_mask(s[0])}" for s in samples],
            "Consider delayed ingestion of reference data or genuinely missing reference "
            "records as alternative causes.",
        ]))
    elif metric == "freshness":
        row = q(f"SELECT CAST(MAX({c}) AS STRING), "
                f"DATEDIFF(CURRENT_DATE(), CAST(MAX({c}) AS DATE)) FROM {t}")
        recent = q(f"SELECT COUNT(CASE WHEN {c} >= DATE_ADD(CURRENT_DATE(), -7) THEN 1 END), "
                   f"COUNT(CASE WHEN {c} >= DATE_ADD(CURRENT_DATE(), -30) THEN 1 END) FROM {t}")
        sched = (fetch_settings() or {}).get(m["table_name"]) or "on-demand"
        blocks.append(_ev("Freshness analysis", [
            f"registered check schedule: {sched} - compare the observed staleness against this "
            "expected cadence before judging it an issue",
            f"most recent {c}: {row[0][0] if row else 'n/a'} ({row[0][1] if row else '?'} days ago)",
            f"records with {c} within the last 7 days: {recent[0][0] if recent else 0}",
            f"records with {c} within the last 30 days: {recent[0][1] if recent else 0}",
            "Distinguish normal ingestion cadence from unexpected staleness using the "
            "recent-results history above.",
        ]))
    elif metric == "schema_check":
        actual = q(f"SELECT column_name FROM `{cur_catalog()}`.information_schema.columns "
                   f"WHERE table_schema = '{SCHEMA}' AND table_name = '{esc(m['table_name'])}' "
                   f"ORDER BY ordinal_position")
        act_names = [r[0] for r in actual]
        expected = p.get("expected") or []
        exp_names = [n for n, _ in expected]
        missing = [n for n in exp_names if n not in act_names]
        extra = [n for n in act_names if n not in exp_names]
        blocks.append(_ev("Schema comparison", [
            f"expected columns ({len(exp_names)}): {_cap(', '.join(exp_names), 400)}",
            f"actual columns ({len(act_names)}): {_cap(', '.join(act_names), 400)}",
            f"expected but missing: {missing or 'none'}",
            f"present but not expected: {extra or 'none'}",
        ]))
    elif metric in ("row_count", "row_count_deviation"):
        total = q(f"SELECT COUNT(*) FROM {t}")[0][0]
        items = [f"current row count: {total}"]
        if metric == "row_count":
            items.append(f"configured bounds: min {p.get('min_rows')}, max {p.get('max_rows')}")
        else:
            exp = p.get("expected_rows")
            try:
                dev = abs(float(total) - float(exp)) / float(exp) * 100.0 if float(exp) else None
                items.append(f"expected rows: {exp}, deviation: {round(dev, 2) if dev is not None else 'n/a'}%")
            except (TypeError, ValueError):
                items.append(f"expected rows: {exp}")
        blocks.append(_ev("Row count analysis", items))
    elif metric == "distinct_count":
        row = q(f"SELECT COUNT(DISTINCT {c}), COUNT(*) FROM {t}")
        blocks.append(_ev("Distinct value analysis", [
            f"distinct values of {c}: {row[0][0] if row else 0} of {row[0][1] if row else 0} total rows",
            f"configured pass threshold: at least {m['threshold']} distinct values",
        ]))
    elif metric == "negative_count":
        row = q(f"SELECT COUNT(CASE WHEN {c} IS NOT NULL AND {c} < 0 THEN 1 END), MIN({c}) FROM {t}")
        samples = q(f"SELECT {c} FROM {t} WHERE {c} IS NOT NULL AND {c} < 0 LIMIT 5")
        blocks.append(_ev("Negative value analysis", [
            f"negative values in {c}: {row[0][0] if row else 0} (minimum value {row[0][1] if row else 'n/a'})",
            *[f"example negative value: {s[0]}" for s in samples],
            "Business exceptions to consider: refunds, returns, adjustments - negative values "
            "are not automatically invalid.",
        ]))
    elif metric == "last_updated_time":
        row = q(f"SELECT CAST(MAX({c}) AS STRING), FLOOR((UNIX_TIMESTAMP(CURRENT_TIMESTAMP()) - "
                f"UNIX_TIMESTAMP(MAX({c}))) / 3600) FROM {t}")
        blocks.append(_ev("Recency analysis", [
            f"most recent {c}: {row[0][0] if row else 'n/a'}",
            f"hours since most recent value: {row[0][1] if row else 'n/a'}",
        ]))
    elif metric == "freshness_delay":
        ing = ident(p.get("ingestion_column") or "ingestion_timestamp")
        row = q(f"SELECT COALESCE(MAX(FLOOR((UNIX_TIMESTAMP({ing}) - UNIX_TIMESTAMP({c})) / 3600)), 0), "
                f"COALESCE(ROUND(AVG(FLOOR((UNIX_TIMESTAMP({ing}) - UNIX_TIMESTAMP({c})) / 3600)), 2), 0) "
                f"FROM {t}")
        blocks.append(_ev("Ingestion delay analysis", [
            f"max delay between {c} and {ing}: {row[0][0] if row else 0} hours",
            f"average delay: {row[0][1] if row else 0} hours",
        ]))
    else:
        blocks.append(f"No metric-specific collector for {metric}; relying on recorded evidence.")
    if not ctx:
        blocks.append("MISSING BUSINESS CONTEXT: no grain, key or business-rule information is "
                      "registered for this table; do not guess - report it in missing_context.")
    return blocks, warns, dup_facts


def diagnosis_history(monitor_id, limit=10):
    """Recent results for a monitor from BOTH sources (in-app + scheduled runs)."""
    rt = f"{cur_catalog()}.dqcc_results.monitor_results"
    st = f"{cur_catalog()}.dqcc_results.scheduled_monitor_results"
    rows = q(f"(SELECT executed_at, observed_value, status FROM {rt} "
             f"WHERE monitor_id = '{esc(monitor_id)}') UNION ALL "
             f"(SELECT executed_at, observed_value, status FROM {st} "
             f"WHERE monitor_id = '{esc(monitor_id)}') "
             f"ORDER BY executed_at DESC LIMIT {limit}")
    return [dict(zip(("executed_at", "observed_value", "status"), r)) for r in rows if r]


def diagnosis_latest_result(monitor_id):
    """Latest result row across BOTH sources (in-app + scheduled), or None."""
    rt = f"{cur_catalog()}.dqcc_results.monitor_results"
    st = f"{cur_catalog()}.dqcc_results.scheduled_monitor_results"
    cols = ("run_id, table_name, metric, column_name, threshold, observed_value, "
            "status, weight, severity, evidence, error, executed_at")
    names = ("run_id", "table_name", "metric", "column_name", "threshold", "observed_value",
             "status", "weight", "severity", "evidence", "error", "executed_at")
    rows = q(f"SELECT {cols} FROM (SELECT {cols}, executed_at AS _ts FROM {rt} "
             f"WHERE monitor_id = '{esc(monitor_id)}' UNION ALL "
             f"SELECT {cols}, executed_at AS _ts FROM {st} "
             f"WHERE monitor_id = '{esc(monitor_id)}') ORDER BY _ts DESC LIMIT 1")
    if not rows or not rows[0]:
        return None
    d = dict(zip(names, rows[0]))
    d["observed_value"] = float(d["observed_value"]) if d["observed_value"] is not None else None
    d["threshold"] = float(d["threshold"]) if d["threshold"] is not None else None
    d["weight"] = int(d["weight"]) if d["weight"] is not None else 0
    return d


def diagnosis_table_alerts(table_name, exclude_monitor):
    """Active issues on the SAME table (issue register, system-synced).
    Sibling failures let the model corroborate or rule out SHARED root
    causes - e.g. one delayed ingestion load breaking freshness, referential
    integrity and row counts at the same time."""
    try:
        rows = q(f"SELECT monitor_id, metric, column_name, status, summary, last_fail_at "
                 f"FROM {issues_table()} WHERE table_name = '{esc(table_name)}' "
                 f"AND status != 'Resolved' AND monitor_id != '{esc(exclude_monitor)}' LIMIT 8")
    except Exception:  # issue register not created yet
        return []
    return [{"monitor_id": r[0], "metric": r[1], "column": r[2] or "", "status": r[3],
             "summary": _cap(r[4], 160), "last_fail_at": r[5]} for r in rows if r and r[0]]


def build_diagnosis_prompt(m, r, ctx, history, ev_blocks, alerts):
    """Assemble the single-call diagnosis prompt: context + config + result +
    history + metric-specific evidence, with the JSON contract appended."""
    metric_desc = METRICS.get(m["metric"], "")
    if ctx:
        ctx_txt = (f"- grain: {ctx['grain']}\n- purpose: {ctx['purpose']}\n"
                   f"- unique/primary keys: {ctx['pk_columns']}\n"
                   f"- relationships: {ctx['fk_notes']}\n"
                   f"- confirmed business rules: {ctx['business_rules']}")
    else:
        ctx_txt = ("- NONE REGISTERED. Do not guess the grain, keys or business rules; "
                   "list what is missing in missing_context and prefer REQUIRES_REVIEW.")
    hist_txt = "\n".join(f"- {h['executed_at']} observed {h['observed_value']} -> {h['status']}" for h in history[:10]) or "- (no history)"
    alerts_txt = "\n".join(
        f"- {a['monitor_id']} ({a['metric']}{' on ' + a['column'] if a['column'] else ''}): "
        f"{a['status']} since {a['last_fail_at'] or '?'} - {a['summary']}" for a in alerts) \
        or "- (no other active issues on this table)"
    err_line = f" Execution error recorded: {_cap(r.get('error'), 300)}." if r.get("error") else ""
    return (
        "You are diagnosing a data quality monitor result. Decide whether the detected violation "
        "is a genuine data quality issue, normal data behaviour, or an incorrectly configured "
        "monitor; use REQUIRES_REVIEW when evidence or business context is insufficient.\n\n"
        f"TABLE: {cur_catalog()}.{SCHEMA}.{m['table_name']}\n"
        f"MONITOR: {m['monitor_id']} - metric {m['metric']} ({metric_desc}), "
        f"column {m.get('column_name') or 'table-level'}, threshold {m['threshold']}, "
        f"severity {m['severity']}, parameters {_cap(json.dumps(m.get('params') or {}), 600)}\n"
        f"RESULT: observed {r.get('observed_value')} with status {r.get('status')}.{err_line}\n"
        f"RECORDED EVIDENCE: {_cap(r.get('evidence'), 300)}\n"
        f"EVIDENCE TIMING: the recorded result is from {r.get('executed_at') or 'unknown time'}; "
        f"the collected evidence below is re-queried from the CURRENT data ({now_str()}) - "
        f"data may have changed since the recorded observation.\n"
        f"BUSINESS CONTEXT (verified with the business unless stated otherwise):\n{ctx_txt}\n"
        f"RECENT RESULTS (newest first; on-demand and scheduled runs):\n{hist_txt}\n\n"
        f"OTHER ACTIVE ISSUES ON THIS TABLE (verified from the issue register): sibling "
        f"failures corroborate or rule out SHARED root causes - e.g. one delayed ingestion "
        f"load can break freshness, referential integrity and row counts together; use "
        f"them when they explain this failure too.\n{alerts_txt}\n\n"
        "COLLECTED DATA EVIDENCE (verified facts queried from the data):\n"
        + "\n\n".join(ev_blocks)[:6000] + "\n\n"
        "Respond with ONLY a raw JSON object (no markdown fences, no commentary) with exactly "
        "these keys:\n"
        '{"classification": one of DATA_QUALITY_ISSUE, NORMAL_DATA_BEHAVIOUR, '
        'INCORRECT_MONITOR_CONFIGURATION, REQUIRES_REVIEW,\n'
        ' "issue_summary": string - what this result means for the business in plain '
        'language; at most 2 short sentences; do NOT restate the observed value, the '
        'affected counts or the check rule - the Issue Summary already displays them,\n'
        ' "supporting_evidence": [at most 3 strings - the most important verified facts, taken '
        'ONLY from the collected evidence above; never invent records],\n'
        ' "data_and_business_context": string - at most 2 sentences: the registered grain, keys '
        'and rules that apply, or exactly what context is missing,\n'
        ' "possible_root_causes": [at most 2 strings - possible explanations, phrased as '
        'unverified possibilities and never as facts; one short sentence each],\n'
        ' "business_impact": string - one sentence,\n'
        ' "deduplication_required": one of REQUIRED, NOT_REQUIRED, REQUIRES_VERIFICATION, '
        'NOT_APPLICABLE - use NOT_APPLICABLE unless the check concerns duplicate keys; never '
        'say REQUIRED without confirmed table grain,\n'
        ' "recommended_actions": [at most 3 strings - ordered by priority, one short '
        'sentence each; every action must be specific to THIS table and column and cite a '
         'verified fact from the evidence (a count, key, value, threshold or date) - no '
         'generic advice such as reviewing or improving the data; omit any action you '
         'cannot ground in the evidence],\n'
        ' "diagnostic_sql": [at most 2 strings - single read-only SELECT statements],\n'
        ' "missing_context": [at most 3 strings - one short line each]}\n'
        "Rules: keep the monitor status (pass/fail) separate from the classification. Recommended "
        "actions must fit THIS metric type - duplicate-removal guidance is valid only when the "
        "check concerns duplicate keys. If the "
        "table grain says the checked key legitimately repeats, classify "
        "INCORRECT_MONITOR_CONFIGURATION rather than recommending deduplication. If business "
        "context is missing or ambiguous, prefer REQUIRES_REVIEW and list what is missing. "
        "Distinguish verified findings from possible explanations. Be concise and "
        "data-driven: state each fact exactly once, never repeat a fact, phrase or "
        "instruction across fields, and prefer exact numbers from the evidence over "
        "prose - respect every cap above. A deterministic safety "
        "layer validates your deduplication verdict afterwards: REQUIRED survives only when "
        "the compared duplicate records are fully identical AND the registered context "
        "explicitly confirms the retention rule; differing business values, timestamp-only "
        "differences, version/history differences or missing context are downgraded to "
        "REQUIRES_VERIFICATION."
    )


def _parse_diagnosis_json(text):
    """Validate the model reply against the diagnosis contract; None when unusable."""
    m = re.search(r"\{.*\}", text or "", re.S)
    if not m:
        return None
    try:
        d = json.loads(m.group(0))
    except ValueError:
        return None
    if not isinstance(d, dict) or str(d.get("classification", "")).strip() not in DIAG_CLASSIFICATIONS:
        return None
    out = {"classification": str(d.get("classification")).strip()}
    for k in ("issue_summary", "data_and_business_context", "business_impact", "deduplication_required"):
        v = d.get(k)
        out[k] = str(v).strip() if v is not None else ""
    if out["deduplication_required"] not in DIAG_DEDUP_ASSESSMENTS:
        out["deduplication_required"] = "NOT_APPLICABLE"  # invalid value: never guessed further
    for k in ("supporting_evidence", "possible_root_causes", "recommended_actions",
              "diagnostic_sql", "missing_context"):
        v = d.get(k)
        if isinstance(v, list):
            out[k] = [str(x).strip() for x in v if str(x).strip()]
        elif v is None or not str(v).strip():
            out[k] = []
        else:
            out[k] = [str(v).strip()]
    # governance: display only single, read-only SELECT statements
    out["diagnostic_sql"] = [s for s in out["diagnostic_sql"]
                             if s.upper().startswith("SELECT") and s.count(";") <= 1]
    # conciseness: dedupe identical AI steps FIRST (so a distinct action is
    # never displaced by an earlier duplicate), then enforce the per-field
    # caps even when the model ignores them
    seen_acts, kept_acts = set(), []
    for a in out["recommended_actions"]:
        key = re.sub(r"\s+", " ", a.lower())
        if key not in seen_acts:
            seen_acts.add(key)
            kept_acts.append(a)
    out["recommended_actions"] = kept_acts
    for k, cap in (("supporting_evidence", 3), ("possible_root_causes", 2),
                   ("recommended_actions", 3), ("diagnostic_sql", 2), ("missing_context", 3)):
        out[k] = out[k][:cap]

    def _sentences(text, n):
        # compact-view length contract: keep at most n sentences (backstop for
        # models that ignore the prompt caps; deterministic safety text never
        # passes through here - it is authored, not model output)
        parts = [p.strip() for p in re.split(r"(?<=[.!?])\s+", str(text)) if p.strip()]
        return " ".join(parts[:n]) if parts else str(text)
    out["issue_summary"] = _sentences(out["issue_summary"], 2)
    out["business_impact"] = _sentences(out["business_impact"], 1)
    out["possible_root_causes"] = [_sentences(c, 1) for c in out["possible_root_causes"]]
    return out


def run_diagnosis(prompt):
    """One ai_query call (temperature 0 for stable output). Returns (parsed|None, raw)."""
    try:
        rows = q(f"SELECT ai_query('{AI_MODEL}', '{esc(prompt)}', "
                 f"modelParameters => named_struct('temperature', 0)) AS out")
    except Exception as exc:
        return None, f"Diagnosis unavailable: {exc}"
    text = (rows[0][0] if rows and rows[0] else "") or "Model returned no output."
    return _parse_diagnosis_json(text), text





@app.route("/table/<table>/diagnose/<monitor_id>")
def diagnose(table, monitor_id):
    require_rank(1)  # URS matrix: diagnosis is open to every role; advisory and read-only
    _ident_or_404(table)
    require_table_visible(table)  # steward domain scoping still applies
    frag = bool(request.args.get("fragment"))  # workspace drawer fetch (async fragment)
    m = next((x for x in fetch_monitors() if x["monitor_id"] == monitor_id), None)
    if not m:
        if frag:
            return "<p class='empty'>Unknown monitor — it may have been removed.</p>"
        return redirect(f"/table/{table}?error=Unknown+monitor+{monitor_id}")
    r = diagnosis_latest_result(monitor_id)
    if not r:
        if frag:
            return "<p class='empty'>No recorded result yet for this monitor — run the checks first.</p>"
        return redirect(f"/table/{table}?error=No+recorded+result+yet+for+{monitor_id}")
    ctx = fetch_table_context(table)
    try:
        ev_blocks, ev_warns, dup_facts = collect_diagnosis_evidence(m, ctx)
    except Exception as exc:
        ev_blocks, ev_warns, dup_facts = [f"evidence collection error: {exc}"], [], None
    history = diagnosis_history(monitor_id)
    # Recent ownership comments for the diagnosis view (read-only; the audit
    # trail itself is untouched — every transition stays in issue_history).
    try:
        comments = [{"at": c[0], "frm": c[1], "to": c[2], "actor": c[3], "note": c[4]}
                    for c in q(f"SELECT changed_at, from_status, to_status, actor, note "
                               f"FROM {issue_history_table()} WHERE monitor_id = '{esc(monitor_id)}' "
                               f"ORDER BY changed_at DESC LIMIT 5")]
    except Exception:
        comments = []
    alerts = diagnosis_table_alerts(m["table_name"], monitor_id)
    prompt = build_diagnosis_prompt(m, r, ctx, history, ev_blocks, alerts)
    parsed, raw = run_diagnosis(prompt)
    safety = _apply_dedup_safety(m, ctx, dup_facts, ev_warns,
                                 (parsed or {}).get("deduplication_required") or "")
    # The deterministic verdict governs the AI's remediation advice (including
    # What to do next): while removal is not established, only read-only,
    # evidence-gathering and business-verification steps may be shown.
    parsed = _govern_remediation(parsed, safety)
    user_names = {u[0]: (u[1] or u[0]) for u in _active_users()}
    return render_template("diagnose.html", table=table, m=m, r=r, d=parsed, raw=raw,
                           model=AI_MODEL, metric_desc=METRICS.get(m["metric"], ""),
                           dedup_relevant=m["metric"] in DEDUP_METRICS, safety=safety,
                           dup=dup_facts, history=history, issue=fetch_issues().get(monitor_id),
                           comments=comments, user_names=user_names, fragment=frag)


if __name__ == "__main__":
    port = int(os.environ.get("DATABRICKS_APP_PORT") or os.environ.get("FLASK_RUN_PORT") or 8000)
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
