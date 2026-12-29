"""Damaged deliveries must be caught, and must not touch published data."""

import csv
import json
from pathlib import Path

import pytest

from dqgov import runner
from dqgov.validation.ingest import DeliveryError


def edit(cfg, day, dataset, change):
    """Rewrites a delivery with change(header, rows) and keeps its control file as it was."""
    path = Path(cfg.batch_path(day)) / f"{dataset}.csv"
    with path.open(newline="") as handle:
        header, *rows = csv.reader(handle)
    header, rows = change(header, rows)
    with path.open("w", newline="") as handle:
        csv.writer(handle, lineterminator="\n").writerows([header, *rows])


def run_day(spark, cfg, index=0):
    day = cfg.generator.business_dates[index]
    run_id, outcomes = runner.run_pipeline(spark, cfg, [day])
    return run_id, outcomes[day]


def detail(spark, cfg, run_id):
    rows = spark.table(cfg.table("ops", "run_log")).where(f"run_id = '{run_id}' AND status <> 'PUBLISHED'")
    return " | ".join(r.detail for r in rows.orderBy("started_at").collect())


def test_missing_column_blocks_the_dataset_and_those_that_need_it(spark, fresh):
    edit(fresh, fresh.generator.business_dates[0], "accounts",
         lambda h, rows: (h[:-1], [r[:-1] for r in rows]))  # fmt: skip
    run_id, outcome = run_day(spark, fresh)
    assert outcome == {"customers": "PUBLISHED", "accounts": "BLOCKED", "transactions": "SKIPPED"}
    assert "ACC_SCHEMA: missing ['updated_at']" in detail(spark, fresh, run_id)
    assert spark.table(fresh.table("curated", "accounts")).count() == 0


def test_changed_amount_is_caught_by_the_control_total(spark, fresh):
    def add_a_cent(header, rows):
        at = header.index("amount")
        good = next(r for r in rows if r[at].replace(".", "").isdigit())
        good[at] = f"{float(good[at]) + 0.01:.2f}"
        return header, rows

    edit(fresh, fresh.generator.business_dates[0], "transactions", add_a_cent)
    run_id, outcome = run_day(spark, fresh)
    assert outcome["transactions"] == "BLOCKED"
    assert "TXN_AMOUNT_TOTAL" in detail(spark, fresh, run_id) and "TXN_COUNT" not in detail(spark, fresh, run_id)


def test_too_many_unreadable_amounts_stop_the_batch(spark, fresh):
    day = fresh.generator.business_dates[0]
    control = Path(fresh.batch_path(day)) / "control.json"

    def comma_decimals(header, rows):
        at, total = header.index("amount"), 0
        for i, row in enumerate(rows):
            if i % 10 == 0:
                row[at] = f"{row[at]},00"
            elif row[at].replace(".", "").replace("-", "").isdigit():
                total += round(float(row[at]) * 100)
        content = json.loads(control.read_text())
        content["transactions"]["amount_total"] = f"{total / 100:.2f}"  # so only the limit can fail
        control.write_text(json.dumps(content))
        return header, rows

    edit(fresh, day, "transactions", comma_decimals)
    run_id, outcome = run_day(spark, fresh)
    assert outcome["transactions"] == "BLOCKED"
    assert detail(spark, fresh, run_id).startswith("TXN_AMOUNT_READABLE")


def test_policy_change_in_configuration_changes_the_outcome(spark, fresh):
    strict = fresh.with_overrides(failure_policy=fresh.failure_policy | {"error": "stop"})
    _, outcome = run_day(spark, strict)
    assert outcome["customers"] == "BLOCKED"


@pytest.mark.parametrize("name", ["customers.csv", "control.json"])
def test_missing_file_stops_the_run_and_is_logged(spark, fresh, name):
    (Path(fresh.batch_path(fresh.generator.business_dates[0])) / name).unlink()
    with pytest.raises(DeliveryError):
        run_day(spark, fresh)
    assert spark.table(fresh.table("ops", "run_log")).where("status = 'FAILED'").count() == 1


def test_lost_records_are_detected(spark, fresh, monkeypatch):
    monkeypatch.setattr(runner.publish, "quarantine", lambda *args: 0)
    with pytest.raises(runner.AccountingError, match="neither accepted nor in quarantine"):
        run_day(spark, fresh)
