"""Saves rule results and turns them into scores."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql import SparkSession

from dqgov.config import PlatformConfig
from dqgov.validation.engine import RuleResult

OVERALL = "overall"


def scores(results: list[RuleResult], weights: dict[str, int]) -> dict[str, float]:
    """Weighted average pass rate from 0 to 100, for each dimension and overall."""
    groups: dict[str, list[RuleResult]] = {OVERALL: list(results)}
    for r in results:
        groups.setdefault(r.rule.dimension, []).append(r)
    return {
        name: 100
        * sum(weights[r.rule.severity] * r.pass_rate for r in items)
        / sum(weights[r.rule.severity] for r in items)
        for name, items in groups.items()
        if items
    }


def save(spark: SparkSession, cfg: PlatformConfig, run_id, batch_id, dataset, results) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    rows = [
        (
            run_id, batch_id, dataset, r.rule.id, r.rule.type, r.rule.dimension, r.rule.severity, r.action,
            r.evaluated, r.failed, r.pass_rate, r.rule.max_failure_pct, r.status, r.detail, now,
        )
        for r in results
    ]  # fmt: skip
    append(spark, cfg.table("ops", "rule_results"), rows)
    append(
        spark,
        cfg.table("ops", "quality_scores"),
        [
            (run_id, batch_id, dataset, name, score, cfg.score_target,
             "MEETS_TARGET" if score >= cfg.score_target else "BELOW_TARGET", now)
            for name, score in scores(results, cfg.score_weights).items()
        ],
    )  # fmt: skip


def append(spark: SparkSession, table: str, rows: list[tuple]) -> None:
    frame = spark.createDataFrame(rows, schema=spark.table(table).schema)
    frame.write.format("delta").mode("append").saveAsTable(table)


def create_views(spark: SparkSession, cfg: PlatformConfig) -> None:
    """The latest result per batch and dataset. Every earlier run stays in the ops tables."""
    for name, source in (("quality_scorecard", "quality_scores"), ("rule_scorecard", "rule_results")):
        spark.sql(f"""
            CREATE OR REPLACE VIEW {cfg.table("gold", name)} AS
            SELECT s.* FROM {cfg.table("ops", source)} s
            JOIN (SELECT batch_id, dataset, max_by(run_id, started_at) AS run_id
                  FROM {cfg.table("ops", "run_log")} WHERE status IN ('PUBLISHED', 'BLOCKED')
                  GROUP BY batch_id, dataset) latest
            USING (run_id, batch_id, dataset)
        """)
