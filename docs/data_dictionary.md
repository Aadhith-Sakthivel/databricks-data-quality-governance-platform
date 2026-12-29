# Data dictionary

All schemas are in the `workspace` catalog. All data is synthetic.

| Table | One row per | Notes |
|---|---|---|
| `dqgov_raw.customers`, `accounts`, `transactions` | source record per batch | Every column is text, as received |
| `dqgov_curated.customers`, `accounts`, `transactions` | business key | Typed. `dq_warnings` lists rules that failed without blocking the record |
| `dqgov_quarantine.customers`, `accounts`, `transactions` | rejected record | `payload` is the source record as JSON. Status is `OPEN` or `RELEASED` |
| `dqgov_ops.rule_results` | rule per dataset, batch and run | Evaluated, failed, pass rate, status, detail |
| `dqgov_ops.quality_scores` | dimension per dataset, batch and run | Score from 0 to 100, plus `overall` |
| `dqgov_ops.run_log` | dataset per batch and run | Record counts, duration, status and reason |
| `dqgov_gold.customer` | customer | Column masks and a row filter by country |
| `dqgov_gold.transaction_secure` | transaction | Dynamic view with masked account numbers |
| `dqgov_gold.daily_activity` | day, country, currency and channel | No personal data |
| `dqgov_gold.quality_scorecard`, `rule_scorecard` | score; rule result | Views of the latest run per batch |
| `dqgov_governance.access_roles` | user and role | User names are stored as SHA-256 hashes |
| `dqgov_governance.grant_log` | grant attempted | `APPLIED` or `SKIPPED` |

## Statuses

| Where | Value | Meaning |
|---|---|---|
| Rule | `PASS`, `WARN`, `FAIL` | No failures; failures published with a warning; failures held in quarantine |
| Rule | `STOP` | The failure blocked the delivery |
| Dataset | `PUBLISHED`, `BLOCKED` | Published; stopped by a rule |
| Dataset | `SKIPPED`, `FAILED` | A dataset it refers to was not published; an error occurred |

## Personal data

| Class | Columns | Shown without the `pii_reader` role |
|---|---|---|
| `name` | `customers.full_name` | `A***` |
| `email` | `customers.email` | `***@example.com` |
| `phone` | `customers.phone` | `*** 42` |
| `national_id` | `customers.national_id` | `REDACTED` |
| `account` | `accounts.account_id`, `transactions.account_id` | `****0123` in the secure view |
