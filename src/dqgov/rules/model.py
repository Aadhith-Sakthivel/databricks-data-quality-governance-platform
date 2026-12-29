"""What a rule is. Rules are written in the contract files, not in code."""

from __future__ import annotations

from dataclasses import dataclass, field

DIMENSIONS = (
    "completeness",
    "uniqueness",
    "validity",
    "referential_integrity",
    "consistency",
    "freshness",
    "accuracy",
)
SEVERITIES = ("critical", "error", "warning")
ACTIONS = ("stop", "quarantine", "warn")

# Rule type -> parameters it needs. Record rules judge one row, dataset rules judge the delivery.
RECORD_TYPES = {
    "not_null": {"column"},
    "castable": {"column"},
    "regex": {"column", "pattern"},
    "in_set": {"column", "values"},
    "range": {"column"},
    "expression": {"expression"},
    "foreign_key": {"column", "references"},
    "unique": {"scope"},
}
DATASET_TYPES = {
    "schema_match": set(),
    "record_count": set(),
    "control_total": {"column"},
    "freshness": {"column", "max_age_hours"},
}
_OPTIONAL = {"range": {"min", "max"}, "foreign_key": {"retry"}}


@dataclass(frozen=True)
class Rule:
    id: str
    type: str
    dimension: str
    severity: str
    action: str | None = None
    max_failure_pct: float | None = None
    params: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        types = RECORD_TYPES | DATASET_TYPES
        if self.type not in types:
            raise ValueError(f"{self.id}: unknown rule type {self.type!r}")
        if self.dimension not in DIMENSIONS:
            raise ValueError(f"{self.id}: unknown dimension {self.dimension!r}")
        if self.severity not in SEVERITIES:
            raise ValueError(f"{self.id}: unknown severity {self.severity!r}")
        if self.action is not None and self.action not in ACTIONS:
            raise ValueError(f"{self.id}: unknown action {self.action!r}")
        if self.is_dataset_rule and self.action == "quarantine":
            raise ValueError(f"{self.id}: a dataset rule cannot quarantine, use stop or warn")
        needed, given = types[self.type], set(self.params)
        if needed - given:
            raise ValueError(f"{self.id}: missing {sorted(needed - given)}")
        if given - needed - _OPTIONAL.get(self.type, set()):
            raise ValueError(f"{self.id}: unexpected {sorted(given - needed)}")
        if self.type == "range" and not given & {"min", "max"}:
            raise ValueError(f"{self.id}: range needs min or max")
        if self.type == "unique" and self.params["scope"] not in ("batch", "history"):
            raise ValueError(f"{self.id}: scope must be batch or history")
        if self.max_failure_pct is not None and not 0 <= self.max_failure_pct <= 100:
            raise ValueError(f"{self.id}: max_failure_pct must be between 0 and 100")

    @classmethod
    def parse(cls, spec: dict) -> Rule:
        known = {"id", "type", "dimension", "severity", "action", "max_failure_pct"}
        if spec.get("max_failure_pct") is not None:
            spec = spec | {"max_failure_pct": float(spec["max_failure_pct"])}
        return cls(
            **{k: v for k, v in spec.items() if k in known},
            params={k: v for k, v in spec.items() if k not in known},
        )

    @property
    def column(self) -> str | None:
        return self.params.get("column")

    @property
    def is_dataset_rule(self) -> bool:
        return self.type in DATASET_TYPES
