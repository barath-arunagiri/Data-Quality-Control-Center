# DQCC — DQ Rule Catalogue & Scoring Design

**Deliverable:** 04 (per URS §7.1) · **Status:** Draft for review · **Date:** 2026-12-02 · **Rev 1.1:** extended metric set added 2026-12-07 · **Platform:** Databricks Free Edition

**Monitoring targets (verified):** `dqcc.retail_raw.customers` (1,002 rows), `dqcc.retail_raw.products` (103 rows), `dqcc.retail_raw.sales` (5,005 rows)

---

## 1. Principles

1. **Computed, never assumed.** Every observed value is computed from the target table by the rule engine. The expected-outcome numbers below come from a verified defect scan and are used ONLY to compare against engine output during validation (URS §6.1, TC-05). They are never a source of detection results.
2. **Weights ≠ severity.** Weight (points) drives the DQ score; severity drives alerting/display. Both are configured per monitor.
3. **Human approval gates activation.** Monitors exist in `pending` state until an authorized engineer deploys them (FR-16).
4. **No remediation.** Rules read only; they never modify source data (URS §2.2).

---

## 2. Metric catalogue (initial POC set)

| # | Metric ID | Dimension | Level | Parameters | Observed value (engine output) | Default pass condition |
|---|---|---|---|---|---|---|
| 1 | `null_percent` | Completeness | Column | `column`, `max_null_pct` (default 0) | % of NULL rows in column | observed ≤ threshold |
| 2 | `duplicate_count` | Uniqueness | Column (key) | `key_column`, `max_duplicates` (default 0) | row_count − distinct(key) | observed ≤ threshold |
| 3 | `format_validity` | Validity | Column | `column`, `regex`, `max_invalid` (default 0) | count of non-matching non-null values | observed ≤ threshold |
| 4 | `range_validity` | Validity | Column (numeric/date) | `column`, `min`, `max` | count of rows outside [min, max] | observed = 0 |
| 5 | `domain_validity` | Validity | Column (string) | `column`, `allowed_values[]` | count of rows with value not in list | observed = 0 |
| 6 | `consistency` | Consistency | Cross-column | `expression`, `tolerance` | count of rows where expression ≠ 0 (beyond tolerance) | observed = 0 |
| 7 | `referential_integrity` | Referential integrity | Cross-table | `column`, `ref_table`, `ref_column` | count of rows with no matching reference | observed = 0 |
| 8 | `freshness` | Freshness | Table | `timestamp_column`, `max_age_days` | days since MAX(timestamp) | observed ≤ threshold |
| 9 | `schema_check` | Schema | Table | `required_columns[]` with expected types | count of missing/mistyped columns | observed = 0 |
| 10 | `row_count` | Volume/anomaly | Table | `min_rows`, `max_rows` (or baseline % band — deferred) | total rows | within bounds |

`volume_anomaly` against a rolling baseline requires run history; in the initial POC `row_count` runs with static bounds and the drift variant is deferred (URS allows conditional features).

### 2a. Extended metric set (v1.1, 2026-12-07)

Sixteen proposed metrics were reviewed and mapped onto the engine's metric functions. Functions marked **NEW** ship in engine v1.1 (app, scheduled pipeline — identical semantics and evaluation everywhere). Existing seed monitors and scores are unchanged until monitors using the new functions are deployed through the approval gate.

| # | Proposed metric | Function id | Status | Observed value | Default pass condition |
|---|---|---|---|---|---|
| 1 | Null Count | `null_count` | **NEW** | count of NULLs | observed ≤ threshold |
| 2 | Null Percentage | `null_percent` | existing | % of NULLs | observed ≤ threshold |
| 3 | Blank Value Count | `blank_count` | **NEW** | non-null empty/whitespace-only strings | observed ≤ threshold |
| 4 | Duplicate Count | `duplicate_count` | existing | repeated keys (NULLs collapse to one group) | observed ≤ threshold |
| 5 | Duplicate Percentage | `duplicate_percent` | **NEW** | % of rows that are duplicate keys | observed ≤ threshold |
| 6 | Distinct Count | `distinct_count` | **NEW** | distinct non-null values | observed ≥ threshold (higher-is-better; warning ≥ 50% of threshold) |
| 7 | Invalid Format | `format_validity` | existing | non-matching non-null values | observed ≤ threshold |
| 8 | Negative Value Count | `negative_count` | **NEW** | numeric values below zero | observed ≤ threshold |
| 9 | Range Validation | `range_validity` | existing | rows outside [min, max] | observed ≤ threshold |
| 10 | Referential Integrity | `referential_integrity` | existing | orphaned keys | observed ≤ threshold |
| 11 | Business Rule Validation | `consistency` | existing | rows violating an expression (e.g. total = qty × price) | observed ≤ threshold |
| 12 | Last Updated Time | `last_updated_time` | **NEW** | hours since the column's most recent value (timestamp surfaced in evidence) | observed ≤ threshold (hours) |
| 13 | Data Freshness Delay | `freshness_delay` | **NEW** | worst-case hours between the business timestamp and `ingestion_timestamp` | observed ≤ threshold (hours) |
| 14 | Row Count | `row_count` | existing | total rows | within [min_rows, max_rows] |
| 15 | Row Count Deviation | `row_count_deviation` | **NEW** | % deviation vs `params.expected_rows` (static baseline) | observed ≤ threshold (%) |
| 16 | Schema Change Detection | `schema_check` | existing | missing/mistyped columns vs expected schema | observed ≤ threshold |

New open decisions:

| ID | Decision | Resolution |
|---|---|---|
| D6 | `distinct_count` direction | first higher-is-better function: pass ≥ threshold, warning ≥ 50% of threshold, fail below |
| D7 | `row_count_deviation` baseline | static configured baseline (`expected_rows`); deviation vs the previous run's result requires reading run history inside the executor — documented deferral |

These are custom SQL/execution functions owned by the DQCC engine — not native Lakehouse Monitoring profile metrics — so their semantics are fully governed by this catalogue.

---

## 3. Status semantics (FR-08)

| Status | Meaning | Score treatment |
|---|---|---|
| `pass` | Observed value satisfies the configured condition | earns full weight |
| `warning` | Observed value breaches pass threshold but stays within the warning band (default: threshold to 2× threshold) | earns half weight *(open decision D1)* |
| `fail` | Observed value breaches the fail threshold | earns 0 |
| `execution_error` | Check could not run (missing table/column, permission, quota) | excluded from score denominator; flagged for attention *(open decision D3)* |

---

## 4. Weights (FR-06) — proposed resolution of presets vs free weights

Tier presets (aligns with the final wireframe):

| Tier | Points | Definition (wireframe guidance) |
|---|---|---|
| Low | 5 | Informational / early-warning; should not dominate the score |
| Medium | 10 | Meaningful but recoverable issues |
| High | 20 | Failing this alone can mark the table Critical — broken keys, freshness SLA breaches |

**Proposal:** Stewards select from the presets; Engineers may additionally enter a custom weight (1–50) — this satisfies FR-06 ("assign a weight") while keeping the UI simple. *(open decision D2)*

---

## 5. Severity

`critical` / `high` / `medium` / `low` — drives alert badge and sort order in the UI only; never used in the score. Default mapping: uniqueness, referential integrity, freshness → critical; completeness, validity, consistency → high; informational/schema, volume → medium/low (configurable per monitor).

---

## 6. Score formula (FR-07)

$$DQ\ Score = \frac{\sum(\text{earned weight of executed checks})}{\sum(\text{weight of enabled, executed checks})}\times 100$$

- `pass` = full weight · `warning` = half weight · `fail` = 0 · `execution_error` = excluded from numerator and denominator.
- Table score = checks on that table; overall score = all enabled checks across tables (the wireframe also shows a 7-day rolling average once run history exists).
- Displayed to one decimal. The DQ score is a configured application metric, NOT an independently certified measure of business-data fitness (URS §6.3).

**Worked example (matches TC-07):** customers with three monitors — email completeness (High 20), customer-id uniqueness (High 20), phone completeness (Medium 10). Email fails, the other two pass:

$$DQ\ Score = \frac{20+10}{20+20+10}\times 100 = 60.0$$

---

## 7. Seed monitor set with VERIFIED expected outcomes

Expected values below were computed directly from the tables on 2026-12-02 (data generated 2026-11-30). The rule engine must independently produce these same observed values (TC-05/TC-06).

### customers (1,002 rows)
| Monitor | Weight seed | Expected observed value | Expected status @ default threshold |
|---|---|---|---|
| `null_percent(email)` | High 20 | 4 nulls (0.40%) | FAIL @ 0% |
| `null_percent(phone)` | Medium 10 | 4 nulls (0.40%) | FAIL @ 0% |
| `format_validity(email, ^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$)` | High 20 | 4 invalid | FAIL @ 0 |
| `duplicate_count(customer_id)` | High 20 | 2 duplicates | FAIL @ 0 |
| `freshness(updated_at, max_age 7d)` | High 20 | 2 days | PASS |
| `schema_check(required 11 columns)` | Low 5 | 0 missing | PASS |

### products (103 rows)
| Monitor | Weight seed | Expected observed value | Expected status @ default threshold |
|---|---|---|---|
| `null_percent(product_name)` | Medium 10 | 1 null | FAIL @ 0% |
| `null_percent(category)` | High 20 | 1 null | FAIL @ 0% |
| `null_percent(stock_quantity)` | Medium 10 | 1 null | FAIL @ 0% |
| `range_validity(price, min 0)` | High 20 | 1 violation | FAIL @ 0 |
| `duplicate_count(product_id)` | High 20 | 3 duplicates | FAIL @ 0 |
| `freshness(updated_at, max_age 7d)` | High 20 | 2 days | PASS |
| `schema_check(required 10 columns)` | Low 5 | 0 missing | PASS |

### sales (5,005 rows)
| Monitor | Weight seed | Expected observed value | Expected status @ default threshold |
|---|---|---|---|
| `duplicate_count(transaction_id)` | High 20 | 5 duplicates | FAIL @ 0 |
| `referential_integrity(customer_id → customers.customer_id)` | High 20 | 3 orphans (non-null keys without a match) | FAIL @ 0 |
| `null_percent(customer_id)` | High 20 | 2 nulls (0.04%) — completeness, not referential | FAIL @ 0% |
| `referential_integrity(product_id → products.product_id)` | High 20 | 3 orphans | FAIL @ 0 |
| `range_validity(quantity, min 0)` | High 20 | 4 violations | FAIL @ 0 |
| `consistency(total_amount − quantity × unit_price, tol 0.01)` | High 20 | 8 violations | FAIL @ 0 |
| `freshness(transaction_date, max_age 7d)` | Medium 10 | 2 days | PASS |
| `schema_check(required 13 columns)` | Low 5 | 0 missing | PASS |

Domain-validity monitors (`customer_status`, `city`, `category`, `payment_method`) are candidates once their value domains are profiled — see open decision D5.

---

## 8. Open decisions requiring sign-off before acceptance testing

| ID | Decision | Proposal |
|---|---|---|
| D1 | Warning credit in score | half weight |
| D2 | Weight entry model | presets for all; custom 1–50 for Engineer role only |
| D3 | `execution_error` treatment | excluded from score denominator, flagged in results |
| D4 | Freshness SLA per table | 7 days for the POC (2-day actual age passes) |
| D5 | Domain-validity allowed-value lists | profile columns first, then confirm lists with data steward |

---

## 9. Traceability

Metrics/parameters → FR-04/FR-05 · Weights → FR-06 · Score & formula → FR-07 · Statuses → FR-08/FR-09 · Severity/alerting → FR-13 · Execution errors → FR-19/TC-12. Verified defect counts double as the Test Data & Scenario Reference (deliverable 05).
