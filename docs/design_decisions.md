# Design decisions

**1. Rules live in YAML contracts, not in code.** A new check is a one-line change that a data owner can review. The contract is validated when it is loaded, so a misspelt rule type or an unknown column stops the run before any data is read. The trade-off is that the engine supports a fixed set of rule types. `expression` covers most other cases.

**2. Severity and action are separate.** Severity says how much a failure matters and sets its weight in the score. The failure policy maps severity to an action: stop, quarantine or warn. One rule can override the action. A policy change is a configuration change.

**3. Some failures stop the whole delivery.** Quarantine suits a few bad rows. If the file is cut short or 10% of the amounts cannot be read, publishing the rest would give wrong totals that look normal. Control totals and `max_failure_pct` stop those batches, and datasets that depend on a blocked one are skipped.

**4. One fault gives one reason.** Only the completeness rules fail on a missing value. The other rules skip it. Otherwise one empty field would count against several dimensions and lower the score more than once.

**5. A rejected record cannot win a duplicate check.** If the first copy of a record is bad and the second is good, the good copy is published. Checking duplicates first would lose both.

**6. The evaluation is written once and read three times.** Counting, publishing and quarantining all read the same staging table. Serverless compute does not support `cache()`, and evaluating three times would cost more and could give different answers while tables change. The staging table is dropped after each run.

**7. Every record is accounted for.** After publishing, the run fails if any raw record is neither accepted nor in quarantine. A test removes the quarantine step to prove that this check works.

**8. Mask functions are applied to the published table, not to curated tables.** A row filter also applies to the pipeline. With a filter on the target of a `MERGE`, hidden rows look missing and would be inserted again. Curated tables are protected by grants, and `gold.customer` carries the masks and the filter.

**9. Two ways to protect data are shown.** Masks and row filters on `gold.customer` hold for every query and need no second object. The dynamic view `gold.transaction_secure` protects a join of large tables without copying it.

**10. Access is denied by default.** The policy functions return nothing readable unless a group membership or a row in `governance.access_roles` allows it. The table stores a hash of the user name, so it holds no email addresses.

## Assumptions

- A transaction is never corrected under the same number. Customers and accounts can change, and the newest delivery wins.
- The control file is correct. If the source calculates it from damaged data, the check cannot see the damage.

## Known limitations

- Groups must already exist. Grants to missing groups are logged as skipped. Until groups exist, roles come from the `access_roles` table.
- The owner of a table can always change its policies. Separation of duties needs a different owner, such as a service principal.
- A bad customer also holds back their accounts and transactions until the customer is corrected. This is deliberate, but one bad parent can hold many good children.
- Records that fail for reasons other than an unknown parent are not retried. The source has to send them again.
- Scores for a batch describe one run. Running an old batch again can improve its score, because parents that arrived later are now known. Earlier results stay in `ops`.
- Quality scores are averages. A very high score can still hide a serious problem in a small group, so the scorecard also lists each failed rule.
