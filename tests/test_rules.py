"""Each rule type against small hand-made records."""

import pytest

from dqgov.config import parse_contract
from dqgov.validation import engine
from dqgov.validation.ingest import Delivery

COLUMNS = {"k": {"type": "string"}, "n": {"type": "decimal(10,2)"}, "c": {"type": "string", "normalise": "upper"},
           "a": {"type": "timestamp"}, "b": {"type": "timestamp"}}  # fmt: skip
RAW = "record_no BIGINT, k STRING, n STRING, c STRING, a STRING, b STRING, batch_id STRING"


@pytest.fixture
def check(spark, small_config):
    def run(spec, rows, accepted=()):
        """rows are dicts. Returns the record numbers that failed."""
        rule = {"id": "R", "dimension": "validity", "severity": "error"} | spec
        contract = parse_contract({"dataset": "d", "description": "", "key": "k", "columns": COLUMNS, "rules": [rule]})
        cfg = small_config.with_overrides(contracts={"d": contract, "p": contract})
        data = [
            (
                i,
                r.get("k", f"K{i}"),
                r.get("n"),
                r.get("c"),
                r.get("a"),
                r.get("b"),
                r.get("batch", "2026-01-02"),
            )
            for i, r in enumerate(rows, 1)
        ]
        df = engine.typed(spark.createDataFrame(data, RAW), contract)
        known = spark.createDataFrame([("P1",)], "k STRING")
        old = spark.createDataFrame(list(accepted), "k STRING, record_id STRING")
        result = engine.evaluate_records(df, contract, cfg, lambda _: known, old)
        failed = sorted(r.record_no for r in result.where("size(failed_rules) > 0").collect())
        assert engine.record_results(result, contract, cfg)[0].failed == len(failed)
        return failed

    return run


def test_not_null_treats_blanks_as_missing(check):
    assert check({"type": "not_null", "column": "c"}, [{"c": "x"}, {"c": "  "}, {"c": None}]) == [2, 3]


def test_castable_ignores_missing_values(check):
    assert check({"type": "castable", "column": "n"}, [{"n": "1.5"}, {"n": "1,5"}, {"n": ""}, {}]) == [2]


def test_regex(check):
    rows = [{"k": "K12"}, {"k": "12"}, {"k": None}]
    assert check({"type": "regex", "column": "k", "pattern": "^K[0-9]+$"}, rows) == [2]


def test_in_set_uses_the_normalised_value(check):
    assert check({"type": "in_set", "column": "c", "values": ["SG"]}, [{"c": " sg "}, {"c": "XX"}, {}]) == [2]


def test_range_includes_its_limits(check):
    rows = [{"n": "0"}, {"n": "10"}, {"n": "10.01"}, {"n": "-0.01"}, {}]
    assert check({"type": "range", "column": "n", "min": 0, "max": 10}, rows) == [3, 4]


def test_expression_is_skipped_when_a_value_is_missing(check):
    rows = [
        {"a": "2026-01-01", "b": "2026-01-02"},
        {"a": "2026-01-03", "b": "2026-01-02"},
        {"a": "2026-01-03"},
    ]
    assert check({"type": "expression", "expression": "b >= a"}, rows) == [2]


def test_foreign_key(check):
    spec = {"type": "foreign_key", "column": "c", "references": "p"}
    assert check(spec, [{"c": "P1"}, {"c": "P2"}, {}]) == [2]


def test_unique_in_a_batch_keeps_one_record(check):
    assert check({"type": "unique", "scope": "batch"}, [{"k": "A"}, {"k": "A"}, {"k": "B"}, {"k": "A"}]) == [
        2,
        4,
    ]


def test_unique_prefers_the_newest_batch_for_records_that_change(check):
    rows = [{"k": "A", "batch": "2026-01-01"}, {"k": "A"}]
    assert check({"type": "unique", "scope": "batch"}, rows) == [1]
    assert check({"type": "unique", "scope": "history"}, rows) == [2]


def test_unique_in_history_ignores_the_same_record_on_a_rerun(check):
    accepted = [("A", "d:2026-01-01:9"), ("B", "d:2026-01-02:2")]
    assert check({"type": "unique", "scope": "history"}, [{"k": "A"}, {"k": "B"}], accepted) == [1]


@pytest.mark.parametrize(
    ("spec", "control", "header", "ok"),
    [
        ({"type": "record_count"}, {"records": 2}, None, True),
        ({"type": "record_count"}, {"records": 3}, None, False),
        ({"type": "control_total", "column": "n"}, {"n_total": "3.50"}, None, True),
        ({"type": "control_total", "column": "n"}, {"n_total": "3.51"}, None, False),
        ({"type": "control_total", "column": "n"}, {}, None, False),
        ({"type": "freshness", "column": "a", "max_age_hours": 24}, {}, None, True),
        ({"type": "freshness", "column": "a", "max_age_hours": 11}, {}, None, False),
        ({"type": "freshness", "column": "b", "max_age_hours": 24}, {}, None, False),
        ({"type": "schema_match"}, {}, None, True),
        ({"type": "schema_match"}, {}, ("record_no", "k", "n", "c", "a", "extra"), False),
    ],
)
def test_dataset_rules(spark, small_config, spec, control, header, ok):
    rule = {"id": "R", "dimension": "accuracy", "severity": "critical"} | spec
    contract = parse_contract({"dataset": "d", "description": "", "key": "k", "columns": COLUMNS, "rules": [rule]})
    day = "2026-01-02"
    rows = [(1, "A", "1.25", "x", "2026-01-02 12:00:00", None, day), (2, "B", "2.25", "x", None, None, day)]
    df = engine.typed(spark.createDataFrame(rows, RAW), contract)
    delivery = Delivery("d", day, header or ("record_no", *COLUMNS), control)
    (result,) = engine.dataset_results(df, contract, small_config, delivery)
    assert (result.failed == 0) is ok
    assert result.stops_batch is not ok
