"""Runs the governance statements. Needs Unity Catalog, so it runs on Databricks only."""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from dqgov.config import PlatformConfig
from dqgov.governance import policies
from dqgov.monitoring.scorecard import append

log = logging.getLogger(__name__)
ROLES = ("pii_reader", "global_reader", "country_reader")


def apply_all(spark: SparkSession, cfg: PlatformConfig) -> dict[str, int]:
    model = policies.load_access_model(cfg)
    statements = [
        policies.role_table(cfg),
        *policies.functions(cfg, model),
        *policies.table_policies(cfg),
        policies.secure_view(cfg),
        *policies.tags(cfg),
    ]
    for statement in statements:
        spark.sql(statement)
    return {"statements": len(statements), **apply_grants(spark, cfg, model)}


def apply_grants(spark: SparkSession, cfg: PlatformConfig, model: policies.AccessModel) -> dict[str, int]:
    """Grants each privilege. A missing group is logged as SKIPPED; any other error stops the run."""
    table = cfg.table("governance", "grant_log")
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {table} (group_name STRING, privilege STRING, target STRING, "
        "status STRING, applied_at TIMESTAMP) USING DELTA COMMENT 'Every grant attempted, with its result'"
    )
    now, rows = datetime.now(UTC).replace(tzinfo=None), []
    for grant in model.grants:
        status = "APPLIED"
        try:
            spark.sql(grant.sql)
        except Exception as error:
            if not _missing_principal(error):
                raise
            status = "SKIPPED: group does not exist"
        rows.append((grant.group, grant.privilege, grant.target, status, now))
    append(spark, table, rows)
    applied = sum(r[3] == "APPLIED" for r in rows)
    return {"grants_applied": applied, "grants_skipped": len(rows) - applied}


def _missing_principal(error: Exception) -> bool:
    text = str(error).upper()
    return "PRINCIPAL_DOES_NOT_EXIST" in text or "COULD NOT FIND PRINCIPAL" in text


def set_my_roles(spark: SparkSession, cfg: PlatformConfig, *roles: tuple[str, str | None]) -> None:
    """Replaces the current user's rows in access_roles. Used to show each role without extra accounts."""
    for role, country in roles:
        if role not in ROLES or (role == "country_reader") != (country is not None):
            raise ValueError(f"Invalid role: {role!r}, {country!r}")
    table = cfg.table("governance", "access_roles")
    me = "sha2(lower(session_user()), 256)"
    spark.sql(f"DELETE FROM {table} WHERE principal_hash = {me}")
    for role, country in roles:
        spark.sql(f"INSERT INTO {table} SELECT {me}, :role, :country", args={"role": role, "country": country})
