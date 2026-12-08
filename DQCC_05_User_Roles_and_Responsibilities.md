# DQCC — User Roles and Responsibilities

Defines who interacts with the Data Quality Control Center (DQCC), what each role may do, and where accountability sits. This document reflects the implemented application: the five-role model aligned with the URS roles matrix (Viewer, Data Steward, Data Ops, Data Engineer — plus a Platform Admin for grants), the FR-16 approval gate, domain-scoped steward visibility, weight-only steward edits, and the FR-15 advisory-only AI diagnosis.

---

## 1. Roles overview

| Role | URS matrix role | Who | Can execute |
| --- | --- | --- | --- |
| **Viewer** | Viewer | Any workspace user with app access (self-select) | View scores & alerts · Inspect results, evidence and generated SQL · Review run history · AI auto-diagnose |
| **Data Steward** | Steward | Domain owners of `customers`, `products`, `sales` (self-select; domain-scoped when granted) | Everything a Viewer can · Propose monitors (pending) · Change monitor **weight** only · Sees **own domain only** · AI auto-diagnose |
| **Data Ops** | Data Ops | Operations team (grant required) | Everything a Viewer can · Run all checks on demand · Manage schedules · AI auto-diagnose · **cannot author or modify monitors** |
| **Data Engineer** | Data Engineer | DQ platform team (grant required) | See all tables · Deploy / cancel / remove monitors · Change weight **and** threshold · Own catalogue & scoring scheme · AI auto-diagnose |
| **Platform Admin** | — (extends the matrix) | Workspace admin (seeded from the workspace `admins` group) | Everything the Data Engineer can · Grant/revoke in-app roles and domains (Users page, section 6) · App deployment (Git), UC grants, warehouse management |
| **DQCC Application (service principal)** | — | `dqcc-app` automation identity | N/A (executes, no decisions): execute monitor SQL on the warehouse · Read/write config & results tables · Call `ai_query` for diagnosis |

Separation of duties (FR-16 gate preserved): stewards **propose** what is measured and may tune weights; only the engineer **commits** (deploy / cancel / remove) and may change thresholds. Data Ops runs the operation — checks and schedules — but can never author or alter monitors. One person may hold several roles in the POC, but the workflow keeps the steps distinct.

---

## 2. Responsibilities by activity

### 2.1 Daily monitoring (both personas)

| Activity | Responsibility | FR |
| --- | --- | --- |
| Review dashboard KPIs (overall/table scores, 7-day trend, checks 24h) | Every role — read and interpret | FR-01/02 |
| Triage the active-alerts feed in severity order (critical → low) | Data Steward (own domain only); other roles see all tables | FR-07/08 |
| Run on-demand checks for a table before/after data drops | Data Ops (Data Engineer / Platform Admin on incidents) | FR-09 |
| Inspect per-monitor results, observed values, evidence | Every role | FR-10 |
| Review run history & score trend for regressions | Every role | FR-11 |

### 2.2 Monitor lifecycle (separated by the FR-16 gate)

| Step | Role | Rules |
| --- | --- | --- |
| Add a monitor via the no-code form — pick one of the **19 active metrics** from the catalogue (`dqcc.dqcc_config.metric_functions`, see section 2.2.1), choose the target column where the metric requires one, and supply that metric's parameters plus threshold, weight, severity | Data Steward · Data Engineer · Platform Admin | Saved as **pending**; never executes or scores; weight 1–50 (presets 5/10/20); threshold semantics follow the metric's `pass_condition` (e.g. null_percent = maximum % allowed, duplicate_count = maximum duplicate rows allowed); **Data Ops and Viewer cannot author monitors** (URS matrix); FR-04/05/06 |
| Change monitor **weight** only | Data Steward · Data Engineer · Platform Admin | Applied immediately to a deployed monitor, audited via `updated_at`; the steward may never change thresholds (URS matrix) |
| Review pending config — validate the metric choice, its **metric-specific parameters** (regex, allowed values, ref table/column, min/max, tolerance, expected schema) · change **weight AND threshold** | Data Engineer · Platform Admin | Use **Copy JSON** to export the definition for review/ticket/PR; a steward who wants a different threshold proposes a new monitor |
| **Deploy** (explicit confirmation) or **Cancel** | Data Engineer (Platform Admin inherits) | Deploy flips `pending → deployed`; monitor starts executing and contributing weight on the next run |
| **Remove** a deployed monitor | Data Engineer only | Flagged `removed`: stops executing and scoring but stays stored for audit — never silently deleted |
| Own the deployed catalogue and the metric dictionary (`dqcc.dqcc_config.metric_functions`): thresholds, weights, severity assignments, seed set of 21 monitors across customers/products/sales | Data Engineer | Changes follow the same pending → deploy path; adding a brand-new metric type is a Git code change (app + notebook engine + pipeline + catalogue row), never an in-app action |

Rationale: a monitor directly changes official DQ scores and opens/closes alerts. Gatekeeping keeps the score trustworthy and creates an audit trail of who committed each definition.

### 2.2.1 The metric catalogue and role boundaries (aligned with `metric_functions`)

The app proposes/deploys monitors **only from the metric dictionary** `dqcc.dqcc_config.metric_functions` — 19 active metrics (engine v1.1; DQCC_03 section 2a defines each one). Roles interact with the catalogue like this:

| Step | Who | What it means |
| --- | --- | --- |
| See what a metric computes | any app user | Table pages and the read-only generated SQL (FR-20) show every deployed metric's exact logic |
| Propose (choose metric + fill parameters) | Data Steward | The no-code form only offers catalogue metrics and enforces the parameters each one declares |
| Validate semantics | DQ Engineer | Checks parameter correctness — regex compiles, ref table/column exist, min/max and tolerance are sane, expected schema matches reality |
| Add a new metric type | DQ Engineer, via Git | Code change across app, notebook engine, scheduled pipeline **plus** a catalogue row — reviewed and deployed like any repo change |

The 19 active metrics by category, with the parameters a steward fills in and our typical use on `customers` / `products` / `sales`:

| Category | Metric | Required parameters | Typical DQCC use |
| --- | --- | --- | --- |
| Completeness | `null_percent`, `null_count`, `blank_count` | column | `customers.email` null %; blank `full_name` |
| Uniqueness | `duplicate_count`, `duplicate_percent`, `uniqueness`, `distinct_count` | key_column | `customers.customer_id`, `products.product_id` keys |
| Validity | `format_validity` | column + regex | email / phone formats |
| Validity | `range_validity` | column (min, max optional) | `price` ≥ 0, `quantity` bounds |
| Validity | `domain_validity` | column + allowed_values | `customer_status`, `product_status`, `payment_method` codes |
| Validity | `negative_count` | numeric column | negative prices / quantities |
| Referential | `referential_integrity` | column + ref_table, ref_column | `sales.customer_id` → `customers`, `sales.product_id` → `products` |
| Consistency | `consistency` | value_col + factor_cols (tolerance optional) | `sales.total_amount` = `quantity` × `unit_price` |
| Freshness | `freshness`, `freshness_delay`, `last_updated_time` | timestamp / ingestion column | `updated_at` within max age |
| Volume | `row_count`, `row_count_deviation` | min_rows/max_rows or expected_rows | customers ≈ 1,000 rows; sales ≈ 5,000 |
| Schema | `schema_check` | expected `[[name, type_family]]` | column contract for each raw table |

How thresholds read per metric (the steward sets them, the engineer validates):

- Most metrics are **lower-is-better**: observed ≤ threshold passes, ≤ 2× threshold warns, above fails (null %, duplicates, invalid values, orphan count, row deviations).
- `distinct_count` is **higher-is-better**: observed ≥ threshold passes, ≥ 50% of it warns, below fails.
- `row_count` passes when rows sit inside the optional `min_rows`/`max_rows` band (no warning band).
- Table-level metrics (`freshness`, `row_count`, `row_count_deviation`, `schema_check`) take no column; all column metrics require one — the form enforces this.

### 2.3 Scheduling (FR-12, POC scope)

| Activity | Role | Rules |
| --- | --- | --- |
| Select per-table schedule (on-demand / daily / weekly) | Data Ops (URS matrix: run checks / change schedule) | Stored in `dqcc.dqcc_config.table_settings` |
| Wire an actual scheduler | Out of POC scope | Documented deferral: runs are on-demand; stored schedule is configuration only |

### 2.4 AI diagnosis (FR-15)

| Activity | Role | Rules |
| --- | --- | --- |
| Trigger **Auto-diagnose** on a failed check | Every role — Viewer included (URS matrix) | Sends monitor definition + observed value + evidence to the LLM (`ai_query`, foundation model) |
| Interpret the returned root-cause hypothesis | Reader | Output is labelled **ADVISORY ONLY** — it never modifies monitors, scores, or data |
| Decide and execute remediation | Data Engineer | Decisions stay with humans; AI output is a lead, not an action |

### 2.5 Transparency & audit (FR-19, FR-20)

| Activity | Role | Rules |
| --- | --- | --- |
| Inspect read-only generated SQL per monitor | Any app user | FR-20: the exact executable SQL is shown; nothing hidden |
| Read run history in `dqcc.dqcc_results.monitor_results` | Any app user | Every run persisted with observed value, status, evidence, executed_at, run_id |
| Change source data or monitor logic directly | **Nobody via the app** | The app is strictly read-only against `retail_raw`; engine logic changes go through the Git repo (review + deploy) |

---

## 3. Access model (implemented)

| Subject | Grants | Purpose |
| --- | --- | --- |
| App service principal (`app-ih4nfh dqcc-app`) | `USE CATALOG` on `dqcc`; `USE SCHEMA, SELECT` on `dqcc.retail_raw`; `USE SCHEMA, SELECT, MODIFY` on `dqcc.dqcc_config` and `dqcc.dqcc_results` | Execute monitor SQL, persist config/results; no write access to monitored data |
| App users | Workspace app access (browser auth) | UI only; SQL executes as the app service principal, not the viewer |
| In-app roles | Granted in `dqcc.dqcc_config.app_users` (Platform Admin managed) | Role-based access inside the UI — see section 6 |
| Engineer person | UC ownership/admin on `dqcc` | Grant management, catalogue governance |

---

## 4. RACI summary

| Activity | Viewer | Data Steward | Data Ops | Data Engineer | Platform Admin |
| --- | --- | --- | --- | --- | --- |
| View scores / alerts / history | R | R (domain) | R | R | R |
| Run all checks | — | — | R | **A** | — |
| Propose monitor | — | R | — | **A** | — |
| Change weight | — | R | — | **A** | — |
| Change threshold | — | — | — | **R/A** | — |
| Deploy / cancel / remove monitor | — | — | — | **R/A** | — |
| Schedule configuration | — | — | R | **A** | — |
| AI diagnosis | R | R | R | R | R |
| Grant / revoke users (Users page) | — | — | — | — | **R/A** |
| App deploy / UC grants / warehouse | — | — | — | C | **R/A** |

R = Responsible · A = Accountable · C = Consulted · I = Informed

---

## 5. Escalation & incident path

1. **Critical/high alert fires** (e.g. duplicate primary keys, orphaned foreign keys) → Data Steward triages same day, runs Auto-diagnose, engages DQ Engineer
2. **Score drops > 5 points run-over-run** → weekly review escalates to catalogue review (thresholds may be mis-tuned vs data drift)
3. **Execution errors** (monitors crash, e.g. permissions/schema changes) → DQ Engineer + Platform Admin; FR-19 requires these surfaced, never silently dropped
4. **Suspected false positive/negative** → raise against the catalogue (DQCC_03); fix follows the pending → deploy gate so the change is reviewed

---

## 6. In-app login & access granting (v1.2, 2026-12-07)

The app now has a login page. **No passwords anywhere**: identity is the Databricks workspace login — the app reads `X-Forwarded-Email` / `X-Forwarded-User` from the headers Databricks Apps forwards with every request, so only users who can already open the app in the workspace reach the login page at all.

### 6.1 Roles at login

| Role | Rank | How it is obtained | Authority |
| --- | --- | --- | --- |
| **Viewer** | 1 | self-select | view scores, alerts, run history, generated SQL · AI auto-diagnose |
| **Data Steward** | 2 | self-select (grant adds domain scoping) | + propose monitors (pending only), change monitor weight only, own-domain visibility |
| **Data Ops** | 3 | grant required | + run checks on demand, manage schedules; cannot author monitors |
| **Data Engineer** | 4 | grant required | + deploy/cancel/remove gate, weight & threshold changes, catalogue ownership |
| **Platform Admin** | 5 | grant required — workspace admins only | + everything, and in-app user access management (Users page) |

### 6.2 Granting and revoking

Grants live in `dqcc.dqcc_config.app_users` (email, role, domain, granted_by, granted_at, status). The **domain** column scopes a Data Steward's visibility — `all`, or a comma-separated table list such as `customers,sales` — set when granting; every other role sees all tables regardless. The two workspace admins are seeded as Platform Admin (`granted_by = workspace-admins-seed`). A Platform Admin grants or revokes roles from the in-app **Users** page; every grant records who made it (audit trail). At sign-in, the granted role is offered directly — a single "Continue as <role>" button, no role cards. Users without a grant see only the two self-select roles (Viewer, Data Steward) plus a note that Data Ops, Data Engineer and Platform Admin are granted by a Platform Admin; selecting a gated role without a grant is refused server-side.

### 6.3 Enforcement

Every route is gated by rank with role-based capability checks (URS matrix): view routes 1+ (Viewer), **auto-diagnose 1+ (every role)**, run-checks and schedules 3+ (Data Ops), deploy / cancel / remove / weight+threshold edits 4+ (Data Engineer), Users/grant/revoke 5 (Platform Admin). Authoring routes — adding monitors and weight-only edits — are restricted to the AUTHOR roles (Data Steward, Data Engineer, Platform Admin), so Data Ops, though senior to the steward, cannot author monitors. A domain-scoped steward is additionally gated per table (403 outside the domain). Unauthorized attempts get a 403 page explaining which role is needed. Sessions are signed cookies (`DQCC_SESSION_SECRET` env var; POC fallback constant — set the env var in production deployments).

### 6.4 Responsibilities display

The login page shows only the roles available to the user. Self-select role cards carry a one-line summary (full responsibilities live in section 2 of this document); granted users continue straight in as their granted role with no cards at all. The header shows the signed-in user and active role with a sign-out link.

### 6.5 Catalog selection (session environment)

The login page also carries a **DQCC catalog selector**: it lists every catalog visible to the app that contains a DQCC deployment (a `dqcc_config` schema — discovered via `SHOW CATALOGS`, cached 10 minutes), defaulting to the app's configured `DQCC_CATALOG`. The chosen catalog is stored in the session and binds everything the user sees: monitors config, results, generated SQL targets, the table inspector's schema lookups, and the header environment label. Sign out resets to the default. Selecting a catalog without a DQCC deployment is refused at login. Role grants (`app_users`) remain app-level (default catalog) so a user keeps their granted rank in every environment.
