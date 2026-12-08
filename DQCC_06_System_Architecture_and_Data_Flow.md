# DQCC — System Architecture, Data Flow & Deployment

*Companion to DQCC_01–05. Describes what was built, how the pieces connect, which sources feed the system, and how deployment works — both for monitors (in-app) and for the app/pipeline themselves (via Git).*

---

## 1. What we built

DQCC (Data Quality Control Center) is a governed, automated data-quality platform on Databricks with five cooperating layers:

| Layer | Asset | What it does |
|---|---|---|
| **1. Data simulation** | `DQCC_01_Synthetic_Data_Generator` (notebook) | Generates a repeatable retail dataset (seeded, `SEED=42`) into `dqcc.retail_raw` — customers, products, sales — with **deliberately injected quality defects** (nulls, duplicate IDs, invalid formats, orphans, mismatches). Written with `mode("overwrite")` so every run replaces, never duplicates. Stands in for real upstream sources in production. |
| **2. Discovery** | `DQCC_02_Table_Inspector` (notebook) | Profiles every table/column in `dqcc.retail_raw` and records findings in `dqcc.dqcc_config.table_settings` — the catalogue that grounds monitor proposals. |
| **3. Rule engine** | `dqcc_sdp` (Lakeflow Spark Declarative Pipeline, Python, serverless + Photon) | Executes **every DEPLOYED monitor** from `dqcc.dqcc_config.monitors` using all 19 metric functions (DQCC_03 §2a), evaluates pass/warning/fail (warning = threshold..2× threshold), and computes weighted DQ scores (pass = full weight, warning = half, fail = 0, execution_error excluded). |
| **4. Application** | `dqcc-app` (Databricks App, Flask + serverless) | The human control plane: login by SSO identity with five-role gating (Viewer / Data Steward / Data Ops / Data Engineer / Platform Admin), domain-scoped steward visibility, dashboard, table pages, on-demand runs, no-code monitor proposals, weight-only steward edits, the deploy/cancel/remove gate, AI auto-diagnose, and admin user management. |
| **5. Orchestration** | `dqcc_daily_quality_cycle` (Lakeflow Job, job_id 106756481389715) | Chains the layers daily at **06:00 IST**: DQCC_01 → DQCC_02 → `dqcc_sdp` pipeline task. Max 1 concurrent run; failure emails. |

Documentation set: `DQCC_03_DQ_Rule_Catalogue_and_Scoring.md` (metrics + scoring), `DQCC_05_User_Roles_and_Responsibilities.md` (roles/gates), this file (architecture + flow + deployment).

---

## 2. How the data flow is connected

```
                       ┌──────────────────────────────────────────────┐
                       │  dqcc_daily_quality_cycle (Lakeflow Job)     │
                       │  daily 06:00 IST                             │
                       └───────────────┬──────────────────────────────┘
                                       │ runs in order
        ┌──────────────────────────────┼───────────────────────────────┐
        ▼                              ▼                               ▼
  ① DQCC_01 notebook            ② DQCC_02 notebook            ③ dqcc_sdp pipeline
  synthetic data                table discovery               rule execution + scoring
        │ writes                       │ writes                       │ reads config
        ▼                              ▼                              ▼
  dqcc.retail_raw               dqcc.dqcc_config.            dqcc.dqcc_config.monitors
  ├─ customers                  └─ table_settings                (DEPLOYED only)
  ├─ products                                                    │
  └─ sales                          ┌────────────────────────────┘
        │ evaluated against         ▼
        └──────────────►  dqcc.dqcc_results
                          ├─ scheduled_monitor_results   (per monitor per day, REPLACE WHERE today)
                          └─ scheduled_score_summary     (per-table + overall weighted score)
                                        │
                                        ▼
                          ┌───────────────────────────┐
                          │  dqcc-app (Databricks App)│
                          │  dashboard · tables ·     │
                          │  alerts · history ·       │
                          │  propose/deploy/diagnose  │
                          └───────────────────────────┘
```

### The loop, step by step

1. **06:00 IST** — the job triggers; tasks run strictly in sequence (`ALL_SUCCESS` dependencies).
2. **Task 1** — DQCC_01 overwrites `retail_raw` with fresh synthetic data containing known defects.
3. **Task 2** — DQCC_02 profiles the new data into `table_settings`.
4. **Task 3** — the pipeline reads only `status = deployed` monitors, evaluates them against `retail_raw`, writes one result row per monitor per day (REPLACE-WHERE: today's rows replaced, history kept), then computes per-table + overall scores.
5. **Any time** — humans open the app: Viewers (everyone) view scores/alerts/history and run AI auto-diagnose; domain-scoped Data Stewards propose monitors and tune weights only; Data Ops run checks on demand and manage schedules; Data Engineers deploy/cancel/remove monitors and change weight + threshold; Platform Admins manage grants.
6. **Next 06:00** — every newly deployed monitor is executed automatically. No manual step anywhere.

### Idempotency and history

- Same-day reruns of Task 3 replace only `run_date = current_date()` rows — never double-count.
- Prior days' rows persist as the score **trend** the dashboard charts.
- DQCC_01's overwrite mode means raw tables always hold exactly one dataset (~1,000 customers / ~100 products / ~5,000 sales) — never duplicates.

---

## 3. Sources and connections

| Source / connection | Location | Used for |
|---|---|---|
| **Synthetic retail data** | `dqcc.retail_raw` (customers, products, sales) | The monitoring targets — all checks evaluate this data |
| **Monitor catalogue** | `dqcc.dqcc_config.monitors` | Single source of truth; app writes (propose/deploy), pipeline reads (execute), status field is the gate |
| **Discovery catalogue** | `dqcc.dqcc_config.table_settings` | Column metadata feeding proposals |
| **Metric dictionary** | `dqcc.dqcc_config.metric_functions` | Canonical definitions of all 19 metrics shared by app, notebook engine and pipeline |
| **Results & scores** | `dqcc.dqcc_results.scheduled_monitor_results`, `.scheduled_score_summary` | Pipeline output; app reads for dashboard/alerts/history |
| **Run history (on-demand)** | `dqcc.dqcc_results.monitor_results` | App "Run all" results |
| **Role grants** | `dqcc.dqcc_config.app_users` | In-app access control (DQCC_05 §6); Platform Admin seeded from workspace admins |
| **Identity** | Databricks workspace/account SSO | Login identity via platform OAuth proxy; non-account users cannot reach the app; account-level (non-workspace) users need IdP sync + CAN_USE share |
| **AI diagnosis** | `ai_query('llama-3.3-70b-instruct')` | Advisory-only auto-diagnose (structured What/Why/Next + technical SQL); never auto-applies |
| **App source code** | GitHub repo `Data-Quality-Control-Center` (`dqcc-app/`) | App deployments snapshot from `main` |
| **Pipeline source code** | Same repo (`Dqcc_pipeline/`) | SDP pipeline sources, version-controlled |

---

## 4. How deployment works

### 4a. Monitor deployment (the in-app quality gate, FR-16)

```
Data Steward / Data Engineer / Platform Admin proposes (no-code form)
      │ status = PENDING  ← proposals never score or execute
      │   (Data Steward may additionally tune WEIGHT only on deployed monitors)
      ▼
Data Engineer reviews  ──► CANCEL (rejected proposals end here)
      │ DEPLOY button (rank ≥ 4 only; 403 for everyone else)
      │   also: edit weight+threshold, REMOVE (status='removed', kept for audit)
      ▼
status = DEPLOYED in dqcc_config.monitors
      │
      ▼
Next 06:00 job cycle (or app "Run all") executes it → results + score impact
```

- The gate is **server-side**: deploy/cancel/remove/edit-config routes return 403 for everyone below Data Engineer; authoring routes (add monitor, weight edit) are restricted to the AUTHOR roles (Steward/Engineer/Admin) so Data Ops cannot author; the pipeline additionally filters `status = deployed` as a second line of defence.
- App "Run all" (Data Ops+) evaluates the deployed set on demand and writes to `monitor_results` for immediate feedback; the scheduled pipeline keeps the daily history in `scheduled_monitor_results`.

### 4b. App deployment (Git → Databricks App)

1. Changes are committed to the GitHub repo `main` branch.
2. A **SNAPSHOT deployment** of `dqcc-app` is created from `main` (`/api/2.0/apps/dqcc-app/deployments`) — Databricks scans the source, builds the app from `app.yaml` + `requirements.txt`, and swaps traffic on success.
3. Deployment status is checked on the app's deployment history (e.g. deployment `01f1f22dea5b16c384077fe331fa0e8f` for the structured-diagnose release).

### 4c. Pipeline & job changes

- `Dqcc_pipeline/` sources are version-controlled; pipeline settings (root path, libraries glob) point at the folder.
- The pipeline runs standalone on demand (manual update / dry run for validation) **and** is invoked by the job's `rule_execution` task — one engine, two triggers.
- Job settings (schedule 06:00 IST, task order, retries, notifications) live on `dqcc_daily_quality_cycle` and are edited like any Lakeflow Job.

---

## 5. Verification snapshot

- Role gate matrix (four-role model): 33/33 checks pass (2026-12-07; all card claims enforced; grant/revoke audited in `app_users`).
- Role gate matrix (five-role URS alignment): 34/34 checks pass (2026-12-08) — Viewer diagnose enabled, steward run-checks revoked, Data Ops added (run/schedule yes, authoring no), domain-scoped steward sees only own tables, weight-only steward edit applied immediately, threshold edit + remove gated to Data Engineer, removed monitors hidden from listings but kept for audit.
- Job validation run `168993894829591`: all 3 tasks SUCCESS (~4 min) — 21 monitor results, overall DQ score 19.4 (customers 26.3, products 23.8, sales 11.1).
- Structured auto-diagnose: parser + live `ai_query` end-to-end verified (10/10).
- App deployment SUCCEEDED from commit `1dda695`.
