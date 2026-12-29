"""Builds the Unity Catalog statements from the contracts and conf/governance.yml.

These functions only return SQL, so they are tested without Databricks. apply.py runs them.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from dqgov.config import ROOT, SCHEMAS, ContractError, PlatformConfig

PRIVILEGES = {"USE SCHEMA", "SELECT", "MODIFY"}
_GROUP = re.compile(r"^[A-Za-z0-9_ -]+$")

# PII class -> what someone without the pii_reader role sees. Each keeps just enough to be useful.
MASKS = {
    "name": "concat(left(value, 1), '***')",
    "email": "concat('***@', split_part(value, '@', 2))",
    "phone": "concat('*** ', right(value, 2))",
    "national_id": "'REDACTED'",
    "account": "concat('****', right(value, 4))",
}


@dataclass(frozen=True)
class Grant:
    group: str
    privilege: str
    kind: str  # SCHEMA or TABLE
    target: str

    @property
    def sql(self) -> str:
        return f"GRANT {self.privilege} ON {self.kind} {self.target} TO `{self.group}`"


@dataclass(frozen=True)
class AccessModel:
    roles: dict[str, str]  # role -> group
    grants: tuple[Grant, ...]


def load_access_model(cfg: PlatformConfig, path: str | Path | None = None) -> AccessModel:
    raw = yaml.safe_load(Path(path or ROOT / "conf" / "governance.yml").read_text())
    grants = []
    for entry in raw["grants"]:
        if entry["schema"] not in SCHEMAS:
            raise ContractError(f"Unknown schema in grant: {entry['schema']!r}")
        for privilege in entry["privileges"]:
            if privilege not in PRIVILEGES:
                raise ContractError(f"Privilege not allowed: {privilege!r}")
            on_table = "object" in entry
            target = cfg.table(entry["schema"], entry["object"]) if on_table else cfg.schema(entry["schema"])
            grants.append(Grant(entry["group"], privilege, "TABLE" if on_table else "SCHEMA", target))
    roles = {name: spec["group"] for name, spec in raw["roles"].items()}
    for group in (*roles.values(), *(g.group for g in grants)):
        if not _GROUP.match(group):
            raise ContractError(f"Unsafe group name: {group!r}")
    if set(roles) != {"pii_reader", "global_reader"}:
        raise ContractError("roles must define pii_reader and global_reader")
    return AccessModel(roles, tuple(grants))


def role_table(cfg: PlatformConfig) -> str:
    return (
        f"CREATE TABLE IF NOT EXISTS {cfg.table('governance', 'access_roles')} ("
        "principal_hash STRING NOT NULL COMMENT 'SHA-256 of the lower-case user name', "
        "role STRING NOT NULL COMMENT 'pii_reader, global_reader or country_reader', "
        "country STRING COMMENT 'Only for country_reader') USING DELTA "
        "COMMENT 'Roles for single users. Groups are preferred'"
    )


def functions(cfg: PlatformConfig, model: AccessModel) -> list[str]:
    """Access is denied unless a group membership or a row in access_roles allows it."""
    roles = cfg.table("governance", "access_roles")
    mine = f"SELECT 1 FROM {roles} r WHERE r.principal_hash = sha2(lower(session_user()), 256)"
    has_pii = cfg.table("governance", "can_read_pii")
    result = [
        f"CREATE OR REPLACE FUNCTION {has_pii}() RETURNS BOOLEAN "
        f"RETURN is_account_group_member('{model.roles['pii_reader']}') "
        f"OR EXISTS({mine} AND r.role = 'pii_reader')",
        f"CREATE OR REPLACE FUNCTION {cfg.table('governance', 'can_read_country')}(row_country STRING) "
        f"RETURNS BOOLEAN RETURN is_account_group_member('{model.roles['global_reader']}') "
        f"OR EXISTS({mine} AND (r.role = 'global_reader' "
        "OR (r.role = 'country_reader' AND r.country = row_country)))",
    ]
    for pii, masked in MASKS.items():
        result.append(
            f"CREATE OR REPLACE FUNCTION {cfg.table('governance', f'mask_{pii}')}(value STRING) RETURNS STRING "
            f"RETURN CASE WHEN value IS NULL OR {has_pii}() THEN value ELSE {masked} END"
        )
    return result


def table_policies(cfg: PlatformConfig) -> list[str]:
    """Column masks and a row filter on gold.customer. They hold for every query, whatever the tool."""
    table = cfg.table("gold", "customer")
    result = [
        f"ALTER TABLE {table} ALTER COLUMN {c.name} SET MASK {cfg.table('governance', f'mask_{c.pii}')}"
        for c in cfg.contracts["customers"].columns
        if c.pii
    ]
    result.append(f"ALTER TABLE {table} SET ROW FILTER {cfg.table('governance', 'can_read_country')} ON (country)")
    return result


def secure_view(cfg: PlatformConfig) -> str:
    """A dynamic view: the same rules for a join of large tables, without copying them to gold."""
    return f"""
        CREATE OR REPLACE VIEW {cfg.table("gold", "transaction_secure")}
        COMMENT 'Transactions with masked account numbers, filtered by country' AS
        SELECT t.transaction_id, {cfg.table("governance", "mask_account")}(t.account_id) AS account_id,
               c.country, t.amount, t.currency, t.channel, t.posted_at
        FROM {cfg.table("curated", "transactions")} t
        JOIN {cfg.table("curated", "accounts")} a ON a.account_id = t.account_id
        JOIN {cfg.table("curated", "customers")} c ON c.customer_id = a.customer_id
        WHERE {cfg.table("governance", "can_read_country")}(c.country)
    """


def tags(cfg: PlatformConfig) -> list[str]:
    """Marks personal data so it can be found with one query on information_schema.column_tags."""
    result = []
    for name, contract in cfg.contracts.items():
        targets = [("raw", name), ("curated", name)] + ([("gold", "customer")] if name == "customers" else [])
        for schema, table in targets:
            for c in contract.columns:
                if c.pii:
                    result.append(
                        f"ALTER TABLE {cfg.table(schema, table)} ALTER COLUMN {c.name} "
                        f"SET TAGS ('dqgov_pii' = '{c.pii}')"
                    )
        result.append(f"ALTER TABLE {cfg.table('quarantine', name)} SET TAGS ('dqgov_pii' = 'payload')")
    return result
