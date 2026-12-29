"""Platform configuration and data contracts, validated when loaded."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from pathlib import Path

import yaml

from dqgov.rules.model import ACTIONS, SEVERITIES, Rule

ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = ("raw", "curated", "quarantine", "gold", "governance", "ops")
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TYPE = re.compile(r"^(string|date|timestamp|decimal\(\d+,\d+\))$")


class ContractError(ValueError):
    """A contract or configuration file is invalid."""


def _identifier(name: str) -> str:
    if not _IDENTIFIER.match(name):
        raise ContractError(f"Unsafe identifier: {name!r}")
    return name


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    description: str = ""
    pii: str | None = None
    normalise: str | None = None

    def __post_init__(self) -> None:
        _identifier(self.name)
        if not _TYPE.match(self.type):
            raise ContractError(f"Unsupported type for {self.name}: {self.type!r}")
        if self.normalise not in (None, "upper"):
            raise ContractError(f"Unsupported normalise for {self.name}: {self.normalise!r}")


@dataclass(frozen=True)
class Contract:
    dataset: str
    description: str
    key: str
    columns: tuple[Column, ...]
    rules: tuple[Rule, ...]

    def __post_init__(self) -> None:
        _identifier(self.dataset)
        names = {c.name for c in self.columns}
        if self.key not in names:
            raise ContractError(f"{self.dataset}: key {self.key!r} is not a column")
        ids = [r.id for r in self.rules]
        if len(ids) != len(set(ids)):
            raise ContractError(f"{self.dataset}: rule ids must be unique")
        for rule in self.rules:
            if rule.column and rule.column not in names:
                raise ContractError(f"{rule.id}: unknown column {rule.column!r}")

    @property
    def column_names(self) -> list[str]:
        return [c.name for c in self.columns]

    @property
    def references(self) -> list[str]:
        return [r.params["references"] for r in self.rules if r.type == "foreign_key"]


@dataclass(frozen=True)
class GeneratorConfig:
    seed: int
    business_dates: tuple[str, ...]
    customers: int
    accounts: int
    daily_transactions: int

    def __post_init__(self) -> None:
        if len(self.business_dates) != 4 or sorted(self.business_dates) != list(self.business_dates):
            raise ContractError("business_dates must hold four ascending dates")
        if min(self.customers, self.accounts) < 400 or self.daily_transactions < 1000:
            raise ContractError("at least 400 customers, 400 accounts and 1000 daily transactions are needed")


@dataclass(frozen=True)
class PlatformConfig:
    catalog: str | None
    schema_prefix: str
    landing_path: str
    failure_policy: dict[str, str]
    score_weights: dict[str, int]
    score_target: float
    generator: GeneratorConfig
    contracts: dict[str, Contract] = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in filter(None, (self.catalog, self.schema_prefix)):
            _identifier(name)
        if set(self.failure_policy) != set(SEVERITIES) or not set(self.failure_policy.values()) <= set(ACTIONS):
            raise ContractError(f"failure_policy must map {SEVERITIES} to one of {ACTIONS}")
        if set(self.score_weights) != set(SEVERITIES) or min(self.score_weights.values()) <= 0:
            raise ContractError(f"score_weights must give a positive weight to each of {SEVERITIES}")

    def schema(self, name: str) -> str:
        if name not in SCHEMAS:
            raise ContractError(f"Unknown schema: {name!r}")
        full = f"{self.schema_prefix}_{name}"
        return f"{self.catalog}.{full}" if self.catalog else full

    def table(self, schema: str, name: str) -> str:
        return f"{self.schema(schema)}.{_identifier(name)}"

    def batch_path(self, batch_id: str) -> str:
        return f"{self.landing_path}/batch_date={batch_id}"

    def action(self, rule: Rule) -> str:
        return rule.action or self.failure_policy[rule.severity]

    @property
    def load_order(self) -> list[str]:
        """Datasets with every referenced dataset first."""
        order: list[str] = []

        def visit(name: str, path: tuple[str, ...]) -> None:
            if name in path:
                raise ContractError(f"Circular reference: {' -> '.join((*path, name))}")
            if name not in self.contracts:
                raise ContractError(f"Unknown referenced dataset: {name!r}")
            for parent in self.contracts[name].references:
                visit(parent, (*path, name))
            if name not in order:
                order.append(name)

        for dataset in self.contracts:
            visit(dataset, ())
        return order

    def with_overrides(self, **changes) -> PlatformConfig:
        return replace(self, **changes)


def parse_contract(raw: dict) -> Contract:
    columns = tuple(Column(name=name, **spec) for name, spec in raw["columns"].items())
    rules = tuple(Rule.parse(spec) for spec in raw["rules"])
    return Contract(raw["dataset"], raw["description"], raw["key"], columns, rules)


def load_config(conf_dir: str | Path | None = None) -> PlatformConfig:
    conf = Path(conf_dir or ROOT / "conf")
    raw = yaml.safe_load((conf / "platform.yml").read_text())
    gen = raw.pop("generator")
    gen["business_dates"] = tuple(str(d) for d in gen["business_dates"])
    contracts = [
        parse_contract(yaml.safe_load(path.read_text())) for path in sorted((conf / "contracts").glob("*.yml"))
    ]
    cfg = PlatformConfig(generator=GeneratorConfig(**gen), contracts={c.dataset: c for c in contracts}, **raw)
    _ = cfg.load_order  # fails early on unknown or circular references
    return cfg
