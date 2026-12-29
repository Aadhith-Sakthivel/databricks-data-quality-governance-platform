# Access model

Defined in [`conf/governance.yml`](../conf/governance.yml). Grants go to groups, and each group gets only what its work needs.

| Group | raw | curated | quarantine | ops | gold |
|---|---|---|---|---|---|
| `dqgov_engineers` | read, write | read, write | | read, write | |
| `dqgov_stewards` | | | read | read | |
| `dqgov_analysts` | | | | | read |
| `account users` (everyone) | | | | | scorecard only |

Two more groups decide what is visible inside `gold`:

| Group | Effect |
|---|---|
| `dqgov_pii_readers` | Sees personal data without masks |
| `dqgov_global_readers` | Sees every country |

Someone in `dqgov_analysts` alone can query `gold.customer` but gets no rows. A row in `governance.access_roles` with the role `country_reader` opens one country.

Grants give access and policies reduce it. Both are needed: a mask does not stop someone from reading a table, and a grant does not hide a column.

## In a real company

- Manage groups in the identity provider and sync them. Do not create them by hand.
- Let a service principal own the tables and run the pipeline, so that nobody can switch off a policy on their own.
- Use one catalog per environment, such as `dev`, `test` and `prod`. This project uses schemas because Free Edition is one small workspace.
- Consider attribute-based policies, which apply masks by tag. The `dqgov_pii` tags set here are plain tags. Attribute-based policies need governed tags.
- Review access regularly using the audit log system table.
