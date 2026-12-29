"""Applies a contract to a set of records: types them, runs every rule and counts the failures."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from dqgov.config import Contract, PlatformConfig
from dqgov.rules.compiler import RAW, known_column, valid_when
from dqgov.rules.model import Rule
from dqgov.validation.ingest import Delivery


@dataclass(frozen=True)
class RuleResult:
    rule: Rule
    action: str
    evaluated: int
    failed: int
    detail: str = ""

    @property
    def pass_rate(self) -> float:
        return 1.0 if self.evaluated == 0 else 1 - self.failed / self.evaluated

    @property
    def stops_batch(self) -> bool:
        """A stop rule failed, or a record rule failed on more records than its limit allows."""
        limit = self.rule.max_failure_pct
        over_limit = limit is not None and self.failed * 100 > limit * self.evaluated
        return self.failed > 0 and (self.action == "stop" or over_limit)

    @property
    def status(self) -> str:
        if self.failed == 0:
            return "PASS"
        return "STOP" if self.stops_batch else {"quarantine": "FAIL", "warn": "WARN"}[self.action]


def typed(raw: DataFrame, contract: Contract) -> DataFrame:
    """Adds typed columns and keeps the source text in a struct. Unreadable values become NULL."""
    columns = []
    for c in contract.columns:
        text = f"nullif(trim({c.name}), '')"
        if c.normalise == "upper":
            text = f"upper({text})"
        columns.append(F.expr(f"try_cast({text} AS {c.type})").alias(c.name))
    return raw.select(
        "record_no",
        "batch_id",
        F.concat_ws(":", F.lit(contract.dataset), "batch_id", "record_no").alias("record_id"),
        F.struct(*contract.column_names).alias(RAW),
        *columns,
    )


def _names_of_failures(rules: list[Rule], passes: Callable[[Rule], str]):
    if not rules:
        return F.array().cast("array<string>")
    flags = [F.when(~F.expr(passes(r)), F.lit(r.id)) for r in rules]
    return F.filter(F.array(*flags), lambda name: name.isNotNull())


def evaluate_records(
    df: DataFrame,
    contract: Contract,
    cfg: PlatformConfig,
    reference: Callable[[str], DataFrame],
    accepted: DataFrame,
) -> DataFrame:
    """Adds failed_rules (the record is held) and dq_warnings (the record is published).

    reference(dataset) returns the accepted keys of another dataset. accepted holds this dataset's
    published keys and record ids, for uniqueness across batches.
    """
    rules = [r for r in contract.rules if not r.is_dataset_rule]
    for rule in (r for r in rules if r.type == "foreign_key"):
        key = cfg.contracts[rule.params["references"]].key
        flag = known_column(rule)
        keys = reference(rule.params["references"]).select(F.col(key).alias(rule.column)).distinct()
        df = df.join(keys.withColumn(flag, F.lit(True)), rule.column, "left")
        df = df.withColumn(flag, F.coalesce(flag, F.lit(False)))

    row_rules = [r for r in rules if r.type != "unique"]
    held = [r for r in row_rules if cfg.action(r) != "warn"]
    warned = [r for r in row_rules if cfg.action(r) == "warn"]
    df = df.withColumns(
        {
            "failed_rules": _names_of_failures(held, valid_when),
            "dq_warnings": _names_of_failures(warned, valid_when),
        }
    )
    for rule in (r for r in rules if r.type == "unique"):
        df = _flag_duplicates(df, contract, rule, cfg.action(rule), accepted)
    return df


def _flag_duplicates(df, contract, rule, action, accepted: DataFrame) -> DataFrame:
    """One good record per key wins. A record that already failed another rule cannot win, so it
    never causes a good record with the same key to be rejected."""
    good = (F.size("failed_rules") == 0) & F.col(contract.key).isNotNull()
    # Scope "history": the first record ever sent wins. Scope "batch": the newest batch wins, so a retried
    # old version never beats the version that has just arrived.
    first = F.col("batch_id") if rule.params["scope"] == "history" else F.desc("batch_id")
    order = Window.partitionBy(contract.key, good).orderBy(first, "record_no")
    duplicate = good & (F.row_number().over(order) > 1)
    if rule.params["scope"] == "history":
        earlier = accepted.select(contract.key, F.col("record_id").alias("_accepted_id"))
        df = df.join(earlier, contract.key, "left")
        already = F.coalesce(F.col("_accepted_id") != F.col("record_id"), F.lit(False))
        duplicate = duplicate | (good & already)
    target = "dq_warnings" if action == "warn" else "failed_rules"
    df = df.withColumn("_duplicate", duplicate)
    df = df.withColumn(
        target, F.when(F.col("_duplicate"), F.array_append(target, F.lit(rule.id))).otherwise(F.col(target))
    )
    return df.drop("_duplicate", "_accepted_id")


def record_results(evaluated: DataFrame, contract: Contract, cfg: PlatformConfig) -> list[RuleResult]:
    """Counts failures for all record rules in one pass."""
    rules = [r for r in contract.rules if not r.is_dataset_rule]
    every = F.concat("failed_rules", "dq_warnings")
    counts = evaluated.agg(
        F.count("*").alias("n"), *[F.count_if(F.array_contains(every, r.id)).alias(r.id) for r in rules]
    ).first()
    return [RuleResult(r, cfg.action(r), counts["n"], counts[r.id]) for r in rules]


def dataset_results(
    records: DataFrame, contract: Contract, cfg: PlatformConfig, delivery: Delivery
) -> list[RuleResult]:
    """Rules about the delivery as a whole: expected columns, control totals and freshness."""
    rules = [r for r in contract.rules if r.is_dataset_rule]
    measures = [F.count("*").alias("records")]
    for r in rules:
        if r.type == "control_total":
            measures.append(F.sum(r.column).alias(r.id))
        elif r.type == "freshness":
            measures.append(F.max(r.column).cast("string").alias(r.id))
    seen = records.agg(*measures).first()
    results = []
    for r in rules:
        ok, detail = _judge(r, contract, delivery, seen)
        action = cfg.action(r)
        results.append(RuleResult(r, "warn" if action == "quarantine" else action, 1, int(not ok), detail))
    return results


def _judge(rule: Rule, contract: Contract, delivery: Delivery, seen) -> tuple[bool, str]:
    if rule.type == "schema_match":
        expected, actual = {"record_no", *contract.column_names}, set(delivery.header)
        detail = f"missing {sorted(expected - actual)}, unexpected {sorted(actual - expected)}"
        return expected == actual, "" if expected == actual else detail
    if rule.type == "record_count":
        expected = delivery.control["records"]
        return seen["records"] == expected, f"expected {expected}, received {seen['records']}"
    if rule.type == "control_total":
        declared = delivery.control.get(f"{rule.column}_total")
        if declared is None:  # a check that cannot run is a failure, not a pass
            return False, f"control.json has no {rule.column}_total"
        actual = seen[rule.id] or Decimal(0)
        return actual == Decimal(declared), f"expected {declared}, received {actual}"
    # freshness, measured against the end of the business date so that reruns give the same answer
    as_of = datetime.fromisoformat(delivery.batch_id) + timedelta(days=1)
    if seen[rule.id] is None:
        return False, f"no readable {rule.column}"
    age = (as_of - datetime.fromisoformat(seen[rule.id])).total_seconds() / 3600
    return age <= rule.params["max_age_hours"], f"newest record is {age:.1f} hours old"
