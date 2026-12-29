"""Runs batches: load, evaluate, decide, publish, record."""

from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, datetime

from pyspark.sql import SparkSession

from dqgov import gold, tables
from dqgov.config import PlatformConfig
from dqgov.monitoring import scorecard
from dqgov.validation import engine, ingest, publish

log = logging.getLogger(__name__)
PUBLISHED, BLOCKED, SKIPPED, FAILED = "PUBLISHED", "BLOCKED", "SKIPPED", "FAILED"


class AccountingError(RuntimeError):
    """Records were lost or invented between the raw layer and the two outputs."""


def run_dataset(spark: SparkSession, cfg: PlatformConfig, dataset: str, batch_id: str, run_id: str) -> dict:
    contract = cfg.contracts[dataset]
    delivery = ingest.read_delivery(cfg, dataset, batch_id)
    ingest.load_raw(spark, cfg, contract, delivery)

    raw = spark.table(cfg.table("raw", dataset)).where(f"batch_id = '{batch_id}'")
    incoming = engine.typed(raw, contract)
    waiting = engine.typed(publish.waiting_records(spark, cfg, contract, batch_id), contract)
    evaluated = engine.evaluate_records(
        incoming.unionByName(waiting),
        contract,
        cfg,
        reference=lambda name: spark.table(cfg.table("curated", name)),
        accepted=spark.table(cfg.table("curated", dataset)),
    )
    # Written once, so the counts, the published rows and the held rows all come from the same evaluation.
    stage = publish.stage_table(cfg, contract)
    evaluated.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(stage)
    try:
        staged = spark.table(stage)
        delivered = staged.where(f"batch_id = '{batch_id}'")
        # Scores describe the new delivery only. Retried records were already scored when they arrived.
        results = engine.dataset_results(delivered, contract, cfg, delivery)
        results += engine.record_results(delivered, contract, cfg)
        scorecard.save(spark, cfg, run_id, batch_id, dataset, results)

        counts = staged.selectExpr(
            f"count_if(batch_id = '{batch_id}') AS received",
            f"count_if(batch_id <> '{batch_id}') AS retried",
            "count_if(size(failed_rules) = 0) AS accepted",
            "count_if(size(failed_rules) > 0) AS quarantined",
        ).first().asDict()  # fmt: skip
        stopped = [r for r in results if r.stops_batch]
        if stopped:
            detail = "; ".join(f"{r.rule.id}: {r.detail or f'{r.failed} of {r.evaluated} failed'}" for r in stopped)
            return {"status": BLOCKED, **counts, "accepted": 0, "quarantined": 0, "detail": detail}

        publish.publish(spark, cfg, contract, batch_id)
        released = publish.quarantine(spark, cfg, contract, batch_id, run_id)
        _account_for_every_record(spark, cfg, dataset, batch_id)
        return {"status": PUBLISHED, **counts, "released": released}
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {stage}")


def _account_for_every_record(spark: SparkSession, cfg: PlatformConfig, dataset: str, batch_id: str) -> None:
    """Every raw record of the batch must be in quarantine as OPEN, or accepted. An accepted record is
    found by its own id, or by its key when a later version of the same key has replaced it."""
    key = cfg.contracts[dataset].key
    lost = spark.sql(f"""
        SELECT count(*) FROM {cfg.table("raw", dataset)} r
        LEFT ANTI JOIN (SELECT record_id FROM {cfg.table("quarantine", dataset)} WHERE status = 'OPEN') q
          ON q.record_id = concat_ws(':', '{dataset}', r.batch_id, r.record_no)
        LEFT ANTI JOIN {cfg.table("curated", dataset)} c ON c.{key} = trim(r.{key})
        WHERE r.batch_id = '{batch_id}'
    """).first()[0]
    if lost:
        raise AccountingError(f"{dataset} {batch_id}: {lost} records are neither accepted nor in quarantine")


def run_batch(spark: SparkSession, cfg: PlatformConfig, batch_id: str, run_id: str) -> dict[str, str]:
    """Processes datasets in dependency order. A blocked dataset also holds back those that refer to it."""
    outcome: dict[str, str] = {}
    for dataset in cfg.load_order:
        started, clock = datetime.now(UTC).replace(tzinfo=None), time.perf_counter()
        blocked_by = [d for d in cfg.contracts[dataset].references if outcome[d] != PUBLISHED]
        entry: dict = {"status": FAILED}
        try:
            if blocked_by:
                entry = {"status": SKIPPED, "detail": f"waiting for {', '.join(blocked_by)}"}
            else:
                entry = run_dataset(spark, cfg, dataset, batch_id, run_id)
        except Exception as error:
            entry["detail"] = f"{type(error).__name__}: {error}"[:500]
            raise
        finally:
            seconds = round(time.perf_counter() - clock, 2)
            outcome[dataset] = entry["status"]
            log.info("%s %s %s in %.1fs %s", batch_id, dataset, entry["status"], seconds, entry.get("detail", ""))
            numbers = [entry.get(k, 0) for k in ("received", "retried", "accepted", "quarantined", "released")]
            row = (
                run_id,
                batch_id,
                dataset,
                entry["status"],
                *numbers,
                seconds,
                entry.get("detail", ""),
                started,
            )
            scorecard.append(spark, cfg.table("ops", "run_log"), [row])
    return outcome


def run_pipeline(spark: SparkSession, cfg: PlatformConfig, batches=None) -> tuple[str, dict[str, dict]]:
    """Runs batches in date order and stops after the first one that is not fully published."""
    tables.create_all(spark, cfg)
    scorecard.create_views(spark, cfg)
    run_id = uuid.uuid4().hex[:12]
    outcomes: dict[str, dict] = {}
    for batch_id in sorted(batches or cfg.generator.business_dates):
        outcomes[batch_id] = run_batch(spark, cfg, batch_id, run_id)
        if set(outcomes[batch_id].values()) != {PUBLISHED}:
            log.warning("%s is not fully published, later batches were not started", batch_id)
            break
    gold.build(spark, cfg)
    return run_id, outcomes
