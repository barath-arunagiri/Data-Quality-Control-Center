# DQCC — Scheduled Quality Run (Spark Declarative Pipeline)
#
# Executes every DEPLOYED monitor from dqcc.dqcc_config.monitors. Data targets
# are resolved per table from dqcc.dqcc_config.table_settings (registered +
# enabled tables only) — registration is the single source of truth, exactly as
# the app resolves targets (registered_location), so pipeline and app always
# agree on where a monitored table lives. Monitors on tables that are not
# registered (or disabled) never execute; the skip is recorded as an
# execution_error row (shows as "Not run" in the app, excluded from scores).
# Metric executors are ported 1:1 from the validated DQCC_04_Rule_Execution_Engine
# (PySpark DataFrame API — regex patterns bypass SQL literal parsing, so no
# DBSQL backslash doubling is needed here). Target table is pipeline-owned and
# refreshed via a REPLACE WHERE flow: each run overwrites today's rows and keeps
# history for prior days (same-day reruns are idempotent).

import json
import os
import re
import uuid
from datetime import datetime, timezone

from pyspark import pipelines as dp
from pyspark.sql import functions as F

CATALOG = os.environ.get("DQCC_CATALOG", "dqcc")
DEFAULT_SCHEMA = os.environ.get("DQCC_SCHEMA", "retail_raw")  # app default; registration (table_settings) wins when present
MONITORS_TABLE = f"{CATALOG}.dqcc_config.monitors"
TABLE_SETTINGS_TABLE = f"{CATALOG}.dqcc_config.table_settings"

WARNING_MULTIPLIER = 2.0  # D1: warning band = threshold .. 2x threshold
HIGHER_IS_BETTER = {"distinct_count"}  # pass when observed >= threshold (warning >= 50% of it)

RESULT_SCHEMA = (
    "run_id STRING, run_date DATE, monitor_id STRING, table_name STRING, "
    "metric STRING, column_name STRING, threshold DOUBLE, observed_value DOUBLE, "
    "status STRING, weight INT, severity STRING, evidence STRING, error STRING, "
    "executed_at STRING"
)


def _ident(name):
    """Validate an identifier coming from config (injection guard)."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", str(name or "")):
        raise ValueError(f"invalid identifier: {name!r}")
    return str(name)


def _registered_locations():
    """table_name -> (catalog, schema) for ENABLED registered tables.
    dqcc_config.table_settings is the single source of truth for where a
    monitored table's data lives (the app resolves the same way via
    registered_location), so pipeline and app never disagree on targets."""
    locs = {}
    for r in spark.read.table(TABLE_SETTINGS_TABLE).collect():
        d = r.asDict()
        if d.get("enabled") is False:
            continue
        locs[d["table_name"]] = (
            _ident(d.get("catalog_name") or CATALOG),
            _ident(d.get("schema_name") or DEFAULT_SCHEMA),
        )
    return locs


def _target(monitor, locs):
    """Fully qualified target of a monitor's table, resolved from
    registration. Unregistered tables raise — the caller records the skip."""
    loc = locs.get(monitor["table_name"])
    if loc is None:
        raise ValueError(
            f"table {monitor['table_name']!r} is not registered "
            "(or disabled) in table_settings")
    return f"`{loc[0]}`.`{loc[1]}`.`{_ident(monitor['table_name'])}`"


def _evaluate(monitor, observed):
    """pass / warning / fail against the configured threshold (catalogue FR-08)."""
    if monitor["metric"] == "row_count":
        p = monitor.get("params") or {}
        lo, hi = p.get("min_rows"), p.get("max_rows")
        ok = (lo is None or observed >= float(lo)) and (hi is None or observed <= float(hi))
        return "pass" if ok else "fail"
    threshold = float(monitor["threshold"] or 0.0)
    if monitor["metric"] in HIGHER_IS_BETTER:
        if observed >= threshold:
            return "pass"
        if observed >= threshold * 0.5:
            return "warning"
        return "fail"
    if observed <= threshold:
        return "pass"
    if observed <= threshold * WARNING_MULTIPLIER:
        return "warning"
    return "fail"


def _run_metric(monitor, locs):
    """Return (observed, evidence) for one monitor. Read-only, never raises here."""
    metric = monitor["metric"]
    column = monitor.get("column_name")
    params = monitor.get("params") or {}
    df = spark.table(_target(monitor, locs))

    if metric == "null_percent":
        c = _ident(column)
        row = df.agg(
            F.count(F.when(F.col(c).isNull(), 1)).alias("nulls"),
            F.count(F.lit(1)).alias("total"),
        ).first()
        nulls, total = int(row["nulls"]), int(row["total"])
        pct = (nulls / total * 100.0) if total else 0.0
        return pct, {"null_count": nulls, "total_rows": total}

    if metric in ("duplicate_count", "uniqueness"):
        # single aggregation (halves table scans); NULLs collapse into one group
        c = _ident(column)
        row = df.agg(
            F.count(F.lit(1)).alias("total"),
            F.count(c).alias("non_null"),
            F.countDistinct(c).alias("distinct"),
        ).first()
        total = int(row["total"])
        non_null = int(row["non_null"])
        distinct = int(row["distinct"])
        groups = distinct + (1 if non_null < total else 0)
        return float(total - groups), {"total_rows": total, "distinct_keys": groups}

    if metric == "format_validity":
        c = _ident(column)
        invalid = df.where(
            F.col(c).isNotNull() & ~F.col(c).rlike(params["regex"])
        ).count()
        return float(invalid), {"regex": params["regex"]}

    if metric == "range_validity":
        value = F.col(_ident(column))
        out_of_range = F.lit(False)
        if params.get("min") is not None:
            out_of_range = out_of_range | (value < F.lit(float(params["min"])))
        if params.get("max") is not None:
            out_of_range = out_of_range | (value > F.lit(float(params["max"])))
        violations = df.where(value.isNotNull() & out_of_range).count()
        return float(violations), {"min": params.get("min"), "max": params.get("max")}

    if metric == "domain_validity":
        allowed = params.get("allowed_values") or []
        if isinstance(allowed, str):
            allowed = [v.strip() for v in allowed.split(",") if v.strip()]
        c = _ident(column)
        violations = df.where(
            F.col(c).isNotNull() & ~F.col(c).isin(allowed)
        ).count()
        return float(violations), {"allowed_values": allowed}

    if metric == "consistency":
        value_col = _ident(params["value_col"])
        expected = F.col(_ident(params["factor_cols"][0]))
        for factor in params["factor_cols"][1:]:
            expected = expected * F.col(_ident(factor))
        difference = F.abs(F.col(value_col) - expected)
        violations = df.where(
            F.col(value_col).isNotNull()
            & (difference > F.lit(float(params.get("tolerance", 0.0))))
        ).count()
        return float(violations), {
            "value_col": params["value_col"],
            "factor_cols": params["factor_cols"],
        }

    if metric == "referential_integrity":
        c = _ident(column)
        ref_loc = locs.get(params["ref_table"])
        if ref_loc is None:
            raise ValueError(
                f"reference table {params['ref_table']!r} is not registered "
                "(or disabled) in table_settings")
        ref = spark.table(
            f"`{ref_loc[0]}`.`{ref_loc[1]}`.`{_ident(params['ref_table'])}`"
        )
        rc = _ident(params["ref_column"])
        child = df.select(c).alias("child")
        parent = ref.select(rc).alias("parent")
        joined = child.join(
            parent, F.col("child." + c) == F.col("parent." + rc), "left"
        )
        orphans = joined.where(
            F.col("child." + c).isNotNull() & F.col("parent." + rc).isNull()
        ).count()
        return float(orphans), {
            "ref_table": params["ref_table"],
            "ref_column": params["ref_column"],
        }

    if metric == "freshness":
        c = _ident(column)
        row = df.agg(
            F.datediff(F.current_date(), F.to_date(F.max(F.col(c)))).alias("age")
        ).first()
        return float(row["age"] or 0), {"max_age_days": float(monitor["threshold"] or 0.0)}

    if metric == "schema_check":
        expected = params.get("expected") or []
        actual = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        missing = [name for name, _ in expected if name not in actual]
        mistyped = [
            name for name, family in expected
            if name in actual and not actual[name].lower().startswith(family)
        ]
        return float(len(missing) + len(mistyped)), {
            "missing": missing,
            "mistyped": mistyped,
        }

    if metric == "row_count":
        total = df.count()
        return float(total), {
            "min_rows": params.get("min_rows"),
            "max_rows": params.get("max_rows"),
        }

    # ---- engine v1.1 extended metrics (DQCC_03 section 2a) ----

    if metric == "null_count":
        c = _ident(column)
        row = df.agg(
            F.count(F.when(F.col(c).isNull(), 1)).alias("nulls"),
            F.count(F.lit(1)).alias("total"),
        ).first()
        nulls, total = int(row["nulls"]), int(row["total"])
        return float(nulls), {"null_count": nulls, "total_rows": total}

    if metric == "blank_count":
        c = _ident(column)
        row = df.agg(
            F.count(
                F.when(F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) == ""), 1)
            ).alias("blanks"),
            F.count(F.lit(1)).alias("total"),
        ).first()
        blanks, total = int(row["blanks"]), int(row["total"])
        return float(blanks), {"blank_count": blanks, "total_rows": total}

    if metric == "duplicate_percent":
        c = _ident(column)
        row = df.agg(
            F.count(F.lit(1)).alias("total"),
            F.count(c).alias("non_null"),
            F.countDistinct(c).alias("distinct"),
        ).first()
        total = int(row["total"])
        non_null = int(row["non_null"])
        distinct = int(row["distinct"])
        groups = distinct + (1 if non_null < total else 0)
        dupes = total - groups
        pct = dupes / total * 100.0 if total else 0.0
        return pct, {"duplicate_count": dupes, "total_rows": total, "duplicate_percent": round(pct, 4)}

    if metric == "distinct_count":
        c = _ident(column)
        row = df.agg(
            F.countDistinct(c).alias("distinct"),
            F.count(F.lit(1)).alias("total"),
        ).first()
        distinct, total = int(row["distinct"]), int(row["total"])
        return float(distinct), {"distinct_count": distinct, "total_rows": total}

    if metric == "negative_count":
        c = _ident(column)
        row = df.agg(
            F.count(F.when(F.col(c).isNotNull() & (F.col(c) < F.lit(0)), 1)).alias("negatives"),
            F.count(F.lit(1)).alias("total"),
        ).first()
        negatives, total = int(row["negatives"]), int(row["total"])
        return float(negatives), {"negative_count": negatives, "total_rows": total}

    if metric == "last_updated_time":
        # observed = hours elapsed since the column's most recent value
        c = _ident(column)
        row = df.agg(
            F.max(F.col(c)).alias("last_value"),
            F.floor(
                (F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp(F.max(F.col(c)))) / 3600
            ).alias("hours"),
        ).first()
        last_value = row["last_value"]
        if last_value is None:
            raise ValueError("no non-null values to measure recency")
        hours = float(row["hours"] or 0)
        return hours, {"last_updated_at": str(last_value), "age_hours": hours}

    if metric == "freshness_delay":
        # observed = worst-case lag in hours between the business timestamp (column)
        # and the ingestion timestamp (params.ingestion_column, default ingestion_timestamp)
        c = _ident(column)
        ing = _ident(params.get("ingestion_column") or "ingestion_timestamp")
        lag_hours = F.floor((F.unix_timestamp(F.col(ing)) - F.unix_timestamp(F.col(c))) / 3600)
        row = df.agg(
            F.max(lag_hours).alias("max_lag"),
            F.round(F.avg(lag_hours), 2).alias("avg_lag"),
        ).first()
        max_lag = float(row["max_lag"] or 0)
        return max_lag, {
            "ingestion_column": params.get("ingestion_column") or "ingestion_timestamp",
            "max_delay_hours": max_lag,
            "avg_delay_hours": float(row["avg_lag"] or 0),
        }

    if metric == "row_count_deviation":
        total = df.count()
        expected = params.get("expected_rows")
        if expected is None:
            raise ValueError("expected_rows parameter required")
        expected = float(expected)
        deviation = abs(total - expected) / expected * 100.0 if expected else 0.0
        return deviation, {
            "row_count": total,
            "expected_rows": int(expected),
            "deviation_percent": round(deviation, 4),
        }

    raise ValueError(f"Unsupported metric: {metric}")


def _deployed_monitors():
    """Deployed monitors from the governed config table (FR-16 gate respected:
    only status='deployed' ever executes; pending monitors are never run)."""
    rows = spark.read.table(MONITORS_TABLE).where("status = 'deployed'").collect()
    monitors = []
    for r in rows:
        m = r.asDict()
        try:
            m["params"] = json.loads(m.get("params") or "{}")
        except ValueError:
            m["params"] = {}
        monitors.append(m)
    return monitors


@dp.table(
    name=f"{CATALOG}.dqcc_results.scheduled_monitor_results",
    replace_where="run_date = current_date()",
    table_properties={"pipelines.reset.allowed": "false"},
    comment=(
        "Scheduled DQ runs: one row per deployed monitor per day "
        "(REPLACE WHERE run_date = current_date(); same-day reruns replace, "
        "prior days kept as run history). Source of monitors: "
        "dqcc.dqcc_config.monitors (deployed only). Targets: resolved per table "
        "from dqcc.dqcc_config.table_settings (registered, enabled only)."
    ),
)
def scheduled_monitor_results():
    """Execute all deployed monitors and emit this run's result rows."""
    monitors = _deployed_monitors()
    locs = _registered_locations()
    run_id = uuid.uuid4().hex[:12]
    now = datetime.now(timezone.utc)
    executed_at = now.strftime("%Y-%m-%d %H:%M:%S")
    run_date = now.date()

    rows = []
    for m in monitors:
        observed, evidence, error = None, {}, ""
        if m["table_name"] not in locs:
            # Registration is the source of truth: a monitor on a table that is
            # not registered (or disabled) never executes. Recorded as an
            # execution_error row — visible as "Not run" in the app, excluded
            # from scores — instead of silently disappearing.
            rows.append((
                run_id, run_date, m["monitor_id"], m["table_name"], m["metric"],
                m.get("column_name") or "", float(m["threshold"] or 0.0), None,
                "execution_error", int(m["weight"] or 0), m["severity"] or "",
                json.dumps({}),
                "table not registered or disabled in table_settings — skipped",
                executed_at,
            ))
            continue
        try:
            observed, evidence = _run_metric(m, locs)
            status = _evaluate(m, observed)
        except Exception as exc:  # execution errors are recorded, not raised (FR-19)
            status, error = "execution_error", str(exc)[:300]
        rows.append((
            run_id, run_date, m["monitor_id"], m["table_name"], m["metric"],
            m.get("column_name") or "", float(m["threshold"] or 0.0), observed,
            status, int(m["weight"] or 0), m["severity"] or "", json.dumps(evidence),
            error, executed_at,
        ))
    return spark.createDataFrame(rows, RESULT_SCHEMA)
