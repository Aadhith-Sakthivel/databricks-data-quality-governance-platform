"""Explicit table definitions. Creating them is safe to repeat."""

from __future__ import annotations

from pyspark.sql import SparkSession

from dqgov.config import SCHEMAS, Contract, PlatformConfig

SCHEMA_COMMENTS = {
    "raw": "Source records as received, all text",
    "curated": "Typed records that passed every blocking rule",
    "quarantine": "Rejected records with reasons. Holds personal data, restricted to data stewards",
    "gold": "Published tables and views for consumers, with masking and row filters",
    "governance": "Access roles, masking functions and grant log",
    "ops": "Rule results, scores and run log",
}
OPS_DDL = {
    ("ops", "rule_results"): "run_id STRING, batch_id STRING, dataset STRING, rule_id STRING, "
    "rule_type STRING, dimension STRING, severity STRING, action STRING, evaluated BIGINT, failed BIGINT, "
    "pass_rate DOUBLE, max_failure_pct DOUBLE, status STRING, detail STRING, evaluated_at TIMESTAMP",
    ("ops", "quality_scores"): "run_id STRING, batch_id STRING, dataset STRING, dimension STRING, "
    "score DOUBLE, target DOUBLE, status STRING, scored_at TIMESTAMP",
    ("ops", "run_log"): "run_id STRING, batch_id STRING, dataset STRING, status STRING, received BIGINT, "
    "retried BIGINT, accepted BIGINT, quarantined BIGINT, released BIGINT, seconds DOUBLE, "
    "detail STRING, started_at TIMESTAMP",
}
QUARANTINE_COLUMNS = (
    "record_id STRING NOT NULL, batch_id STRING, record_no BIGINT, failed_rules ARRAY<STRING>, "
    "payload STRING, status STRING, attempts INT, first_seen_at TIMESTAMP, last_checked_at TIMESTAMP, "
    "released_batch_id STRING, run_id STRING"
)


def _quoted(text: str) -> str:
    return "'" + text.replace("'", "\\'") + "'"


def raw_columns(contract: Contract) -> str:
    business = ", ".join(f"{name} STRING" for name in contract.column_names)
    return f"record_no BIGINT, {business}, batch_id STRING NOT NULL, source_file STRING, ingested_at TIMESTAMP"


def curated_columns(contract: Contract) -> str:
    business = ", ".join(
        f"{c.name} {c.type.upper()}{' NOT NULL' if c.name == contract.key else ''} COMMENT {_quoted(c.description)}"
        for c in contract.columns
    )
    return (
        f"{business}, dq_warnings ARRAY<STRING>, record_id STRING, row_hash STRING, batch_id STRING, "
        "accepted_batch_id STRING"
    )


def definitions(cfg: PlatformConfig) -> dict[tuple[str, str], tuple[str, str]]:
    """(schema, table) -> (columns, comment)"""
    result = {key: (columns, "") for key, columns in OPS_DDL.items()}
    for name, contract in cfg.contracts.items():
        result["raw", name] = (raw_columns(contract), contract.description)
        result["curated", name] = (curated_columns(contract), contract.description)
        result["quarantine", name] = (QUARANTINE_COLUMNS, f"Rejected {name} records")
    return result


def create_all(spark: SparkSession, cfg: PlatformConfig) -> None:
    for schema in SCHEMAS:
        comment = _quoted(SCHEMA_COMMENTS[schema])
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.schema(schema)} COMMENT {comment}")
    for (schema, name), (columns, comment) in definitions(cfg).items():
        suffix = f" COMMENT {_quoted(comment)}" if comment else ""
        spark.sql(f"CREATE TABLE IF NOT EXISTS {cfg.table(schema, name)} ({columns}) USING DELTA{suffix}")


def drop_all(spark: SparkSession, cfg: PlatformConfig) -> None:
    """Removes this project's schemas only. Used by tests and the reset cell in the setup notebook."""
    for schema in SCHEMAS:
        spark.sql(f"DROP SCHEMA IF EXISTS {cfg.schema(schema)} CASCADE")
