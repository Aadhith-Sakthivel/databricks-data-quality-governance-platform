"""Loads one delivery into the raw layer without changing it."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dqgov.config import Contract, PlatformConfig


class DeliveryError(RuntimeError):
    """The files for a batch are missing or incomplete."""


@dataclass(frozen=True)
class Delivery:
    dataset: str
    batch_id: str
    header: tuple[str, ...]
    control: dict


def read_delivery(cfg: PlatformConfig, dataset: str, batch_id: str) -> Delivery:
    folder = Path(cfg.batch_path(batch_id))
    file, control_file = folder / f"{dataset}.csv", folder / "control.json"
    for path in (file, control_file):
        if not path.exists():
            raise DeliveryError(f"Missing file: {path}")
    control = json.loads(control_file.read_text()).get(dataset)
    if not control or "records" not in control:
        raise DeliveryError(f"control.json has no record count for {dataset}")
    with file.open(encoding="utf-8") as handle:
        header = tuple(handle.readline().rstrip("\r\n").split(","))
    return Delivery(dataset, batch_id, header, control)


def load_raw(spark: SparkSession, cfg: PlatformConfig, contract: Contract, delivery: Delivery) -> None:
    """Replaces this batch in the raw table, so a second delivery overwrites the first."""
    path = f"{cfg.batch_path(delivery.batch_id)}/{contract.dataset}.csv"
    schema = ", ".join(f"`{name}` STRING" for name in delivery.header)
    source = spark.read.csv(path, schema=schema, header=True, enforceSchema=True)
    present = set(delivery.header)
    columns = [
        F.col(name) if name in present else F.lit(None).cast("string").alias(name) for name in contract.column_names
    ]
    record_no = F.expr("try_cast(record_no AS BIGINT)") if "record_no" in present else F.lit(None)
    (
        source.select(
            record_no.cast("bigint").alias("record_no"),
            *columns,
            F.lit(delivery.batch_id).alias("batch_id"),
            F.lit(f"{contract.dataset}.csv").alias("source_file"),
            F.current_timestamp().alias("ingested_at"),
        )
        .write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"batch_id = '{delivery.batch_id}'")
        .saveAsTable(cfg.table("raw", contract.dataset))
    )
