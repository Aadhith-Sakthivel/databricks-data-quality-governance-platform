# Data quality and governance platform on Databricks

Checks daily data deliveries against contracts, holds bad records with their reasons, scores the quality of every delivery, and controls who can see personal data with Unity Catalog.

> This is a portfolio project. The company and all data are synthetic, including names, emails and identity numbers.

## The problem

Several teams in a fictional financial company use the same customer, account and transaction data. They find duplicates, missing values and wrong amounts, usually after a report is already out. Nobody can say how good the data is today, and too many people can read personal details.

The goals are to:

- define quality rules once, in files that a data owner can read
- keep bad records out of reports without losing them
- stop a delivery that is damaged as a whole
- give every delivery a score that can be traced back to single rules
- show each person only the rows and columns their role allows

## Architecture

```mermaid
flowchart LR
  files["Daily deliveries<br/>customers, accounts, transactions<br/>control.json"]
  contracts["Contracts in YAML<br/>columns, rules, severity, PII class"]
  raw["raw<br/>records as received"]
  engine{"Rule engine<br/>34 rules, 7 dimensions"}
  curated["curated<br/>typed, clean records"]
  quarantine["quarantine<br/>rejected records with reasons"]
  blocked["Batch blocked<br/>nothing published"]
  ops["ops<br/>rule results, scores, run log"]
  gold["gold<br/>masked and filtered tables,<br/>secure view, scorecard"]
  governance["governance<br/>roles, mask functions, grant log"]
  files --> raw --> engine
  contracts --> engine
  engine -- "pass or warning" --> curated --> gold
  engine -- "record fails" --> quarantine
  engine -- "delivery fails" --> blocked
  quarantine -. "released when the account arrives" .-> curated
  engine --> ops --> gold
  contracts --> governance --> gold
```

**Stack:** PySpark, Spark SQL, Delta Lake, Unity Catalog, Python, YAML, pytest, GitHub Actions.

## How it works

**1. Contracts.** Each dataset has a [contract](conf/contracts) with its columns, personal data classes and rules:

```yaml
- {id: TXN_AMOUNT_READABLE, type: castable, dimension: validity, severity: error, column: amount, max_failure_pct: 5}
- {id: TXN_ACCOUNT_KNOWN, type: foreign_key, dimension: referential_integrity, severity: error, column: account_id, references: accounts, retry: true}
```

**2. Failure policy.** The severity of a rule decides what happens. The mapping is [configuration](conf/platform.yml).

| Severity | Default action | Example |
|---|---|---|
| Critical | Stop: nothing from the delivery is published | Record count differs from the control file |
| Error | Quarantine: the record is held, the rest is published | Negative amount |
| Warning | Warn: the record is published and marked | Badly formatted email |

A rule can also have a limit. If more than 5% of amounts cannot be read, the feed is broken and the whole delivery stops.

**3. Quarantine.** Each dataset has its own quarantine table with the original record, the failed rules and a status. Transactions that arrive before their account are released when the account arrives.

**4. Scorecard.** Each rule has a pass rate. Scores are averages weighted by severity, for each dimension and overall.

| Dimension | Rules | Example |
|---|---:|---|
| Completeness | 6 | Mandatory fields are filled |
| Uniqueness | 3 | No repeated transaction, within a file or across days |
| Validity | 12 | Values have the right format, type and range |
| Referential integrity | 2 | Every transaction belongs to a known account |
| Consistency | 4 | Posting date is not before the event date |
| Freshness | 3 | The newest record is less than 24 hours old |
| Accuracy | 4 | Counts and amounts match the source control file |

**5. Governance.** Masks, tags and the row filter are generated from the contracts and the [access model](docs/access_model.md). Access is denied unless a role allows it.

## Results

Measured on Databricks Free Edition (serverless) on 29 December 2026. The data covers four daily deliveries.

| Check | Result |
|---|---|
| Records received | 4,926 customers, 6,936 accounts, 200,350 transactions |
| Faults planted and found | Equal for all 21 rules with faults |
| Records held in quarantine | 130 customers, 180 accounts, 1,750 transactions |
| Held, then released when the account arrived | 5 transactions |
| Damaged delivery | Blocked: 35,069 of 50,100 records arrived, and the amount total did not match |
| Same delivery, sent again | Published: 49,650 records accepted |
| Late account file on 11 November | Freshness 0, overall score 95.12 against a target of 99 |
| Everything run again, before and after the access controls were applied | Same records in all six curated and quarantine tables |
| Customers visible with no role / Singapore analyst / full access | 0 / 913 / 4,496 |
| Grants | 2 applied, 15 skipped because the groups do not exist in this workspace |

The pipeline took about four minutes for all four deliveries. Every other delivery scored above the target.

## Screenshots from Databricks

**A damaged delivery is blocked.** Everything else is published. `retried` counts held records that were checked again.

![Run log with eleven datasets published and one blocked](screenshots/01_run_log.png)

**The source sends it again and it is published.**

![Run log after the redelivery](screenshots/02_redelivery.png)

**Held records by reason.** The last row shows the five transactions that were released.

![Quarantined records grouped by failed rule](screenshots/03_quarantine.png)

**The number of faults found equals the number planted, for every rule.**

![Planted and found faults for 21 rules](screenshots/04_planted_and_found.png)

**Scorecard.** The accounts file of 11 November arrived too late.

![Quality score by dimension, dataset and day](screenshots/05_scorecard.png)

**The same five customers, for two roles.** An analyst for Singapore sees masked values:

![Masked customer rows](screenshots/06_masked_rows.png)

Someone with both reader roles sees everything:

![The same rows without masks](screenshots/07_full_access.png)

**Lineage** recorded by Unity Catalog, first 14 of 26 links:

![Source and target tables from the lineage system table](screenshots/08_lineage.png)

## Run it on Databricks Free Edition

1. In Databricks, create a Git folder from this repository.
2. Open `notebooks/` and run `01_data_generation` to `05_unity_catalog` in order on serverless compute.
3. Use [the screenshot guide](docs/screenshot_guide.md) to capture results.

If your catalog is not called `workspace`, change `catalog` and `landing_path` in [`conf/platform.yml`](conf/platform.yml).

## Run the tests locally

You need Python 3.11 or later and Java 17 or 21.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
ruff check .
pytest -q                            # everything
pytest -q tests/test_contracts.py    # under a second, no Spark
```

The first run downloads the Delta Lake JARs from Maven Central.

| Suite | Tests | Covers |
|---|---:|---|
| `test_contracts` | 18 | Contract validation, scoring, generated governance SQL, repeatable data |
| `test_rules` | 20 | Every rule type, with missing values and limits |
| `test_pipeline` | 8 | Planted faults against found faults, release from quarantine, redelivery, rerun safety |
| `test_failures` | 7 | Missing columns and files, changed amounts, broken feeds, lost records |

Local tests use open-source Spark, which has no Unity Catalog. They check the governance SQL as text. Masks and filters are only exercised on Databricks, in notebook 05.

## Repository structure

```text
conf/          platform settings, access model and one contract per dataset
notebooks/     five notebooks to run in order
src/dqgov/     rules, validation, monitoring, governance, generator and runner
tests/         four test suites
docs/          design decisions, access model, data dictionary, interview questions
sql/           sample queries
architecture/  diagram source
screenshots/   images from Databricks
```

## Performance and cost

- All rules on a dataset are counted in one pass. Adding a rule does not add a scan, except for foreign keys and uniqueness, which need a join or a window.
- Rules compile to built-in Spark functions, not Python UDFs.
- Everything runs within Databricks Free Edition. No paid cloud service is needed.

## What this project proves

- Rules in configuration can find every planted fault, with an exact count per rule.
- A damaged delivery can be stopped without touching data that is already published.
- Every record can be traced to either the published table or quarantine.

## What this project does not prove

- Performance at enterprise scale. The data fits easily on one machine.
- Access control with many real users. Roles are shown by switching the role of one user.
- Compliance with any regulation. Masking is one technical control among many that would be needed.

## More detail

- [Design decisions, assumptions and known limitations](docs/design_decisions.md)
- [Access model](docs/access_model.md)
- [Data dictionary](docs/data_dictionary.md)
- [Sample queries](sql/sample_queries.sql)
- [Interview questions with answers](docs/interview_questions.md)
