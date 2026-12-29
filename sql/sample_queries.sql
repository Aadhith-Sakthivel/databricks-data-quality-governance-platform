-- Sample queries. Change the catalog if yours is not called "workspace".

-- Overall score per dataset over time
SELECT batch_id, dataset, round(score, 2) AS score, status
FROM workspace.dqgov_gold.quality_scorecard
WHERE dimension = 'overall'
ORDER BY dataset, batch_id;

-- The rules that hold back the most records
SELECT rule_id, dimension, sum(failed) AS failed, round(100 * sum(failed) / sum(evaluated), 3) AS failed_pct
FROM workspace.dqgov_gold.rule_scorecard
WHERE action = 'quarantine'
GROUP BY ALL
ORDER BY failed DESC
LIMIT 10;

-- How long records have been waiting in quarantine
SELECT array_join(failed_rules, ', ') AS reason, count(*) AS records, min(batch_id) AS oldest_batch
FROM workspace.dqgov_quarantine.transactions
WHERE status = 'OPEN'
GROUP BY ALL
ORDER BY records DESC;

-- Why was a delivery blocked?
SELECT batch_id, dataset, status, detail, started_at
FROM workspace.dqgov_ops.run_log
WHERE status IN ('BLOCKED', 'SKIPPED', 'FAILED')
ORDER BY started_at DESC;

-- Where is personal data stored?
SELECT schema_name, table_name, column_name, tag_value AS pii_class
FROM workspace.information_schema.column_tags
WHERE tag_name = 'dqgov_pii'
ORDER BY ALL;

-- Who can read what? (shows group names)
SELECT grantee, table_schema, table_name, privilege_type
FROM workspace.information_schema.table_privileges
WHERE table_schema LIKE 'dqgov_%' AND grantee LIKE 'dqgov_%'
ORDER BY ALL;
