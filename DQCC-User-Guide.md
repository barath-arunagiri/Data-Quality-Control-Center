# DQCC — Data Quality Control Center
## Complete Product Overview & User Guide

DQCC is a **no-code data-quality monitoring application** that runs natively on Databricks (Databricks Apps + Unity Catalog + Databricks SQL + Lakeflow). It lets business teams register tables, configure quality checks without writing code, see weighted quality scores, triage alerts, and get AI-generated, evidence-grounded diagnoses of failures — all governed by a five-role access model with domain-level scoping.

---

## 1. What DQCC does

| Capability | Summary |
| --- | --- |
| **Table registration** | Register Unity Catalog tables into monitoring scope with business context (domain, owner, purpose, grain) — a 4-step workflow: catalog → schema → table → apply tags |
| **No-code monitors** | Configure column/table-level quality checks through forms — no SQL required |
| **Weighted scoring** | Every table gets a 0–100 DQ score computed from deployed monitors' weights, thresholds and severities |
| **Active alerts & issue tracking** | Failed checks become trackable issues with assignment, lifecycle states and full audit history |
| **AI Data Quality Diagnosis** | Advisory, evidence-grounded diagnosis of any failed check (re-queries live data, proposes safe next steps) |
| **Scheduling** | Per-table schedules for recurring checks (on-demand runs also supported) |
| **User & access management** | In-app user registry with five roles, domain grants, activation/deactivation — SSO via Databricks login |

**Platform**: Databricks Apps (Flask + databricks-sdk), Unity Catalog tables for all app data, serverless SQL warehouse for check execution, Lakeflow four-task architecture for scheduled processing, and a Unity Catalog-served LLM (`system.ai.gpt-oss-120b`) for diagnosis. Runs on Databricks Free Edition.

---

## 2. Roles and permissions (the access model)

Access is enforced **in the backend on every action** — the UI only hides what a role cannot do; it cannot be bypassed. Roles cannot be self-elevated.

| | Viewer | Data Steward | Data Ops | Data Engineer | Platform Admin |
| --- | --- | --- | --- | --- | --- |
| Rank | 1 | 2 | 3 | 4 | 5 |
| Login | Explicit grant | Explicit grant | Explicit grant | Explicit grant | Explicit grant |
| Scope | Authorized domains | **Assigned domains only** | All domains (or granted) | All workspace tables | All domains |
| View dashboards, scores, alerts, results | ✔ | ✔ (own domain) | ✔ | ✔ | ✔ |
| Trigger AI diagnosis | ✔ | ✔ | ✔ | ✔ | ✔ |
| Register tables | — | ✔ (own domain) | — | ✔ | ✔ |
| Propose monitors (saved pending) | — | ✔ (weight only on edit) | — | ✔ | ✔ |
| Adjust monitor weights | — | ✔ | — | ✔ | ✔ |
| Change thresholds / severities | — | — | — | ✔ | ✔ |
| Run checks | — | — | ✔ | ✔ | ✔ |
| Manage schedules | — | — | ✔ | ✔ | ✔ |
| Deploy / cancel / remove monitors | — | — | — | ✔ (approval gate) | ✔ |
| Assign issues | — | ✔ (within domain) | ✔ | ✔ | ✔ |
| Change issue status | — | — | ✔ | ✔ | ✔ |
| Manage users, roles, domain grants | — | — | — | — | ✔ |

Notes
* **Viewer** is fully read-only plus advisory diagnosis — it never runs anything.
* **Data Steward** is the domain persona: sees only granted domains, proposes monitors that never score until deployed, and may assign issues within the domain.
* **Data Ops** is the operational persona: runs checks and manages schedules but can never author or modify monitors.
* **Data Engineer** is the gate authority: owns weights, thresholds, severities, the metric catalogue, and the pending → deployed approval gate.
* **Platform Admin** = everything the Engineer can do plus user/role/domain management. External workspace administration (Git deploys, UC grants, warehouse management) is separate and requires Databricks privileges outside the app.
* **My Access**: every user can click their role badge (top-right) to see their identity, role, authorized domains, access basis, allowed and restricted capabilities — always reflecting their actual grant.

---

## 3. Getting started

### Sign in
1. Open the app URL — Databricks Apps handles authentication with your **workspace login (SSO)**; the app has no login page and no passwords or tokens exist anywhere in it.
2. Your role, display name and authorized domains come from your DQCC grant (`app_users`), resolved from the forwarded identity on first request. If you are not registered yet, you get a blocked page asking you to request access from a Platform Admin — nothing is granted automatically.
3. Once granted, you land directly on the Dashboard; the top bar shows your avatar initial, name and role, and the account menu expands the full responsibilities card.

If your intended role needs a grant, ask a Platform Admin to add you under **Users** (they pick the role, domain(s), and see a permission preview before confirming).

### Add a table (register — 4-step workflow)
Who: Data Steward (own domains), Data Engineer, Platform Admin.
1. Open **Data Discovery** (Add Table).
2. **Step 1 — Select catalog**, then **Step 2 — Select schema** (live from Unity Catalog).
3. **Step 3 — Select table**: pick one or more tables (search box available; already-registered tables are disabled). The page shows the full `catalog.schema.<table>` identity being registered — tables are always identified fully qualified, never by bare name.
4. **Step 4 — Apply tags**: **business domain** (required) and **table owner**; optional **purpose** and **grain** (what one row represents).
5. The app validates server-side: your domain grant covers the chosen domain, table-name uniqueness across catalogs, and that the app's service principal can actually read each table (else it names the missing `GRANT SELECT`).
6. Registration only writes the table's settings/context — **no monitors are created and nothing runs yet**.

### Configure monitors (no-code)
Open the table's page and add checks per column or table:

| Metric | What it checks |
| --- | --- |
| null / blank percent | Share of nulls or empty strings in a column |
| duplicate count / percent / uniqueness | Repeated key values |
| domain validity | Values outside an allowed list |
| range validity | Numeric/date values outside bounds |
| format validity | Regex conformance (stored as valid JSON) |
| referential integrity | Orphaned foreign keys vs a reference table |
| freshness | Rows within the freshness SLA window |
| schema check | Column drift against the registered schema |
| row count deviation | Volume vs expected baseline |
| consistency | Cross-column/cross-table agreement |

Each monitor has a **threshold** (pass/fail limit), **weight** (score impact) and **severity** (critical / major / minor).

### The approval gate
* Steward-proposed monitors are saved **pending** — they never affect scores.
* A Data Engineer or Platform Admin reviews and **deploys** (or cancels) them. Deployment is the explicit approval step.
* Deployed monitors can be edited (Engineer+), re-deployed, or **removed** from scoring.

### Run checks and read results
* **Data Ops+** can run a single table's checks or all configured checks on demand; schedules run them automatically.
* Results are stored with status (pass / warning / fail), observed value, threshold, weight, severity, and **evidence** (the actual counts/keys found).
* Percent-type metrics display as percentages (null %, duplicate %, row-count deviation).
* The **table score** = weighted percentage of earned points across deployed monitors: pass = 1.0, warning = 0.5, fail = 0.0. Execution errors are excluded, not penalized.

### Triage alerts and issues
* Failed checks appear in **Active Alerts** with the failing monitor, column, observed vs threshold, and the current issue state.
* **Data Steward+** may **assign** an issue to any eligible active user whose domain grant covers the table (dropdown next to Issue Status). **Data Ops+** may also change status.
* Lifecycle: **Open → Assigned → In Progress → Pending Revalidation → Resolved**. Resolving requires the check to have **passed since the failure** (revalidation gate); a later failure automatically reopens a resolved issue (reopened count tracked).
* Every transition is audited in `issue_history` (actor, from/to state, note, run).

### Data Quality Diagnosis (advisory)
* Available to **every role**, on any failed check.
* Re-queries the live data for metric-specific evidence (duplicate groups, orphan counts, freshness windows, schema diffs…), then asks the LLM for a structured verdict.
* The page shows, in order: **Verdict** (classification + one-two sentence summary + business impact + verified evidence), **What to do next** (short, safe steps), and collapsible detail (possible causes, run-time evidence, diagnostic SQL, dedup safety assessment, issue ownership, history).
* **Safety governance is deterministic, not AI**: for duplicate-type checks, a safety verdict (REQUIRED / REQUIRES_VERIFICATION / NOT_REQUIRED) decides whether cleanup may be recommended. Until evidence AND a registered retention policy establish it, only read-only verification steps are shown and AI deletion/merge suggestions are withheld (visible in a transparency list, never actionable). The AI cannot override this.
* Diagnosis never modifies data — read-only by construction.

### Scheduling
Data Ops/Engineer/Admin can set per-table schedules for recurring checks. The dashboard shows the scheduled count and last sync; results from scheduled runs appear in the same history and alerting flow.

---

## 4. Where the data lives (Unity Catalog)

| Object | Purpose |
| --- | --- |
| `dqcc_config.monitors` | Monitor definitions (metric, column, threshold, weight, severity, params, status) |
| `dqcc_config.table_settings` | Registered tables + business context (domain, purpose, owner, grain — plus load_type for earlier registrations; no longer collected at registration) |
| `dqcc_results.monitor_results` | On-demand check results with evidence |
| `dqcc_results.scheduled_monitor_results` | Scheduled check results (same schema) |
| `dqcc_config.app_users` | In-app user registry (email, role, domain, status, granted_by/at) |
| `dqcc_config.quality_issues` | Issue register (status, assignee, resolution, reopen count) |
| `dqcc_config.issue_history` | Full issue audit trail |
| `dqcc_config.alert_states` | Alert state per monitor |
| `dqcc_config.table_context` | Extended business context used by diagnosis |

All check execution goes through the workspace's serverless SQL warehouse; monitored tables are read by the app's service principal (least-privilege: grant SELECT only on registered tables).

---

## 5. Guardrails & guarantees

* **Backend enforcement** — every route re-checks role, domain visibility and eligibility; the UI cannot grant capabilities.
* **No self-elevation** — gated roles can never be reached by self-select; grants only come from a Platform Admin through the Users page.
* **Domain scoping** — Stewards (and grant-limited users) see and act only within their granted domains, everywhere: catalogs, tables, alerts, assignment, diagnosis.
* **Read-only diagnosis** — the AI path never mutates data; remediation advice is governed by the deterministic safety verdict.
* **Evidence-grounded advice** — recommended actions must cite verified facts from collected evidence; ungroundable or generic advice is suppressed.
* **Auditability** — issue transitions, grants, and monitor lifecycle changes are all recorded with actor and timestamp.
* **No secrets in the app** — identity is the Databricks login; no passwords or tokens are stored.

## 6. Known limitations

* Databricks **Free Edition** only; scheduling capacity follows Free Edition limits.
* My Access shows the workspace email as identity (display names are not carried in the session).
* The standalone `/issues` page exists alongside the dashboard's Active Alerts view; the dashboard is the primary surface.
* Diagnosis depends on LLM availability via `ai_query`; evidence collection is always local and deterministic.
* Monitor proposals by Stewards cannot change thresholds — that requires an Engineer.

---
*Guide generated from the application source (commit history through Dec 2026). For a live tour: sign in as Viewer for the read-only experience, or ask a Platform Admin for a guided role walkthrough.*
