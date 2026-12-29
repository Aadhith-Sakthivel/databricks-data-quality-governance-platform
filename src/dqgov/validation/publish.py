"""Moves evaluated records to the curated table or to quarantine. Both steps can be repeated."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dqgov.config import Contract, PlatformConfig
from dqgov.rules.compiler import RAW


def stage_table(cfg: PlatformConfig, contract: Contract) -> str:
    return cfg.table("raw", f"stage_{contract.dataset}")


def waiting_records(spark: SparkSession, cfg: PlatformConfig, contract: Contract, batch_id: str) -> DataFrame:
    """Open records from earlier batches held only by rules marked retry, such as an unknown account."""
    retry = [r.id for r in contract.rules if r.params.get("retry")]
    retry_ids = F.array(*[F.lit(r) for r in retry]) if retry else F.array().cast("array<string>")
    source = ", ".join(f"{name} STRING" for name in contract.column_names)
    return (
        spark.table(cfg.table("quarantine", contract.dataset))
        .where((F.col("status") == "OPEN") & (F.col("batch_id") < batch_id))
        .where(F.size(F.array_except("failed_rules", retry_ids)) == 0)
        .select("record_no", F.from_json("payload", source).alias("p"), "batch_id")
        .select("record_no", "p.*", "batch_id")
    )


def publish(spark: SparkSession, cfg: PlatformConfig, contract: Contract, batch_id: str) -> None:
    """Merges accepted records. An older batch never overwrites a newer one, and an unchanged record
    is left alone, so running a batch again changes nothing."""
    names = contract.column_names
    spark.table(stage_table(cfg, contract)).where(F.size("failed_rules") == 0).select(
        *names,
        "dq_warnings",
        "record_id",
        F.sha2(F.to_json(F.struct(*names)), 256).alias("row_hash"),
        "batch_id",
        F.lit(batch_id).alias("accepted_batch_id"),
    ).createOrReplaceTempView(f"dqgov_accept_{contract.dataset}")
    changed = [n for n in (*names, "dq_warnings", "record_id", "row_hash", "batch_id", "accepted_batch_id")]
    spark.sql(f"""
        MERGE INTO {cfg.table("curated", contract.dataset)} t USING dqgov_accept_{contract.dataset} s
        ON t.{contract.key} = s.{contract.key}
        WHEN MATCHED AND s.batch_id >= t.batch_id AND s.row_hash <> t.row_hash
          THEN UPDATE SET {", ".join(f"{n} = s.{n}" for n in changed)}
        WHEN NOT MATCHED THEN INSERT ({", ".join(changed)}) VALUES ({", ".join(f"s.{n}" for n in changed)})
    """)


def quarantine(spark: SparkSession, cfg: PlatformConfig, contract: Contract, batch_id: str, run_id: str) -> int:
    """Holds rejected records and releases held ones that now pass. Returns the number released."""
    target = cfg.table("quarantine", contract.dataset)
    spark.table(stage_table(cfg, contract)).select(
        "record_id",
        "batch_id",
        "record_no",
        "failed_rules",
        F.to_json(RAW).alias("payload"),
        F.when(F.size("failed_rules") == 0, "RELEASED").otherwise("OPEN").alias("status"),
    ).createOrReplaceTempView(f"dqgov_check_{contract.dataset}")
    spark.sql(f"""
        MERGE INTO {target} t USING dqgov_check_{contract.dataset} s ON t.record_id = s.record_id
        WHEN MATCHED AND t.status = 'OPEN' AND s.status = 'RELEASED'
          THEN UPDATE SET status = 'RELEASED', released_batch_id = '{batch_id}', attempts = t.attempts + 1,
                          last_checked_at = current_timestamp(), run_id = '{run_id}'
        WHEN MATCHED AND t.status = 'OPEN'
          THEN UPDATE SET failed_rules = s.failed_rules, payload = s.payload, attempts = t.attempts + 1,
                          last_checked_at = current_timestamp(), run_id = '{run_id}'
        WHEN NOT MATCHED AND s.status = 'OPEN'
          THEN INSERT (record_id, batch_id, record_no, failed_rules, payload, status, attempts,
                       first_seen_at, last_checked_at, run_id)
               VALUES (s.record_id, s.batch_id, s.record_no, s.failed_rules, s.payload, 'OPEN', 1,
                       current_timestamp(), current_timestamp(), '{run_id}')
    """)
    return (
        spark.table(target)
        .where(f"status = 'RELEASED' AND run_id = '{run_id}'")
        .where(F.col("released_batch_id") == batch_id)
        .count()
    )
