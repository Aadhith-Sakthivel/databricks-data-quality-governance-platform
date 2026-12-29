"""Four daily batches from file to scorecard, compared with the faults that were planted."""

from collections import Counter

from pyspark.sql import functions as F

from dqgov import runner
from dqgov.generator import accept_redelivery

VOLATILE = {"attempts", "first_seen_at", "last_checked_at", "run_id", "ingested_at"}


def results(spark, cfg, run_id, batch_id):
    rows = spark.table(cfg.table("ops", "rule_results")).where(f"run_id='{run_id}' AND batch_id='{batch_id}'")
    return {r.rule_id: r for r in rows.collect()}


def snapshot(spark, cfg):
    """Order-independent fingerprint of every business table, without run times and counters."""
    result = {}
    for schema in ("curated", "quarantine"):
        for name in cfg.contracts:
            df = spark.table(cfg.table(schema, name)).drop(*VOLATILE)
            result[schema, name] = tuple(
                df.agg(F.count("*"), F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)"))).first()
            )
    df = spark.table(cfg.table("gold", "daily_activity"))
    result["gold"] = tuple(df.agg(F.count("*"), F.sum("transactions"), F.sum("amount")).first())
    return result


def test_only_the_damaged_delivery_is_blocked(loaded):
    _, _, outcomes = loaded
    days = list(outcomes.values())
    assert all(set(day.values()) == {"PUBLISHED"} for day in days[:3])
    assert days[3] == {"customers": "PUBLISHED", "accounts": "PUBLISHED", "transactions": "BLOCKED"}


def test_every_rule_finds_exactly_the_planted_faults(spark, loaded, manifest):
    cfg, run_id, _ = loaded
    for batch_id in cfg.generator.business_dates[:3]:
        planted = Counter(manifest[batch_id]["planted"])
        planted["TXN_ACCOUNT_KNOWN"] += planted.pop("TXN_EARLY", 0)
        found = {k: r.failed for k, r in results(spark, cfg, run_id, batch_id).items() if r.failed}
        assert found == {k: v for k, v in planted.items() if v}, batch_id


def test_blocked_batch_publishes_nothing_and_says_why(spark, loaded):
    cfg, run_id, _ = loaded
    day = cfg.generator.business_dates[-1]
    found = results(spark, cfg, run_id, day)
    assert found["TXN_COUNT"].status == found["TXN_AMOUNT_TOTAL"].status == "STOP"
    for schema in ("curated", "quarantine"):
        assert spark.table(cfg.table(schema, "transactions")).where(f"batch_id = '{day}'").count() == 0
    log = spark.table(cfg.table("ops", "run_log")).where("status = 'BLOCKED'").collect()
    assert len(log) == 1 and "TXN_COUNT" in log[0].detail


def test_early_transactions_are_released_when_the_account_arrives(spark, loaded):
    cfg, _, _ = loaded
    days = cfg.generator.business_dates
    released = spark.table(cfg.table("quarantine", "transactions")).where("status = 'RELEASED'").collect()
    assert len(released) == 5
    assert {(r.batch_id, r.released_batch_id) for r in released} == {(days[1], days[2])}
    accepted = spark.table(cfg.table("curated", "transactions")).where("account_id = 'A900000001'")
    assert accepted.where(f"batch_id = '{days[1]}'").count() == 5


def test_curated_tables_hold_only_clean_records(spark, loaded):
    cfg, _, _ = loaded
    for name, contract in cfg.contracts.items():
        df = spark.table(cfg.table("curated", name))
        assert df.count() == df.select(contract.key).distinct().count()
        assert df.where(f"{contract.key} IS NULL").count() == 0
    assert spark.table(cfg.table("curated", "transactions")).where("amount <= 0 OR amount IS NULL").count() == 0


def test_warnings_are_published_and_marked(spark, loaded, manifest):
    cfg, _, _ = loaded
    marked = spark.table(cfg.table("curated", "transactions")).where("array_contains(dq_warnings, 'TXN_CHANNEL')")
    days = cfg.generator.business_dates[:3]
    assert marked.count() == sum(manifest[d]["planted"]["TXN_CHANNEL"] for d in days)


def test_scorecard_is_computed_from_the_rule_results(spark, loaded):
    cfg, _, _ = loaded
    weights = cfg.score_weights
    expected = {}
    for r in spark.table(cfg.table("gold", "rule_scorecard")).collect():
        for dimension in (r.dimension, "overall"):
            total = expected.setdefault((r.batch_id, r.dataset, dimension), [0, 0])
            total[0] += weights[r.severity] * (r.evaluated - r.failed) / r.evaluated
            total[1] += weights[r.severity]
    actual = {(r.batch_id, r.dataset, r.dimension): r.score
              for r in spark.table(cfg.table("gold", "quality_scorecard")).collect()}  # fmt: skip
    assert actual.keys() == expected.keys()
    for key, (points, weight) in expected.items():
        assert abs(actual[key] - 100 * points / weight) < 1e-9


def test_redelivery_then_full_rerun_changes_nothing_more(spark, fresh, manifest):
    day = fresh.generator.business_dates[-1]
    runner.run_pipeline(spark, fresh)
    accept_redelivery(fresh.landing_path, day)
    _, outcome = runner.run_pipeline(spark, fresh, [day])
    assert set(outcome[day].values()) == {"PUBLISHED"}

    received = sum(manifest[d]["records"]["transactions"] for d in fresh.generator.business_dates)
    accepted = spark.table(fresh.table("curated", "transactions")).count()
    held = spark.table(fresh.table("quarantine", "transactions")).where("status = 'OPEN'").count()
    assert accepted + held == received

    before = snapshot(spark, fresh)
    _, outcomes = runner.run_pipeline(spark, fresh)
    assert all(set(o.values()) == {"PUBLISHED"} for o in outcomes.values())
    assert snapshot(spark, fresh) == before
