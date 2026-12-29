"""Configuration, rule definitions, scoring, governance SQL and the generator. No Spark needed."""

import json
from dataclasses import replace

import pytest

from dqgov.config import ContractError, load_config, parse_contract
from dqgov.generator import SourceGenerator
from dqgov.governance import policies
from dqgov.monitoring.scorecard import scores
from dqgov.rules.compiler import valid_when
from dqgov.rules.model import DIMENSIONS, Rule
from dqgov.validation.engine import RuleResult


def rule(**spec):
    return Rule.parse({"id": "R", "dimension": "validity", "severity": "error"} | spec)


@pytest.fixture(scope="module")
def cfg():
    return load_config()


def test_datasets_load_after_the_ones_they_refer_to(cfg):
    assert cfg.load_order == ["customers", "accounts", "transactions"]


def test_every_quality_dimension_is_covered(cfg):
    assert {r.dimension for c in cfg.contracts.values() for r in c.rules} == set(DIMENSIONS)


@pytest.mark.parametrize(
    "spec",
    [
        {"type": "regexp", "column": "a"},
        {"type": "regex", "column": "a"},
        {"type": "range", "column": "a"},
        {"type": "not_null", "column": "a", "colour": "red"},
        {"type": "not_null", "column": "a", "severity": "fatal"},
        {"type": "not_null", "column": "a", "max_failure_pct": 120},
        {"type": "unique", "scope": "sometimes"},
        {"type": "record_count", "action": "quarantine"},
    ],
)
def test_invalid_rules_are_refused(spec):
    with pytest.raises(ValueError):
        rule(**spec)


def test_contract_refuses_unknown_columns_and_unsafe_names():
    base = {"dataset": "d", "description": "", "key": "k", "columns": {"k": {"type": "string"}}, "rules": []}
    parse_contract(base)
    bad_rule = {
        "id": "R",
        "type": "not_null",
        "dimension": "completeness",
        "severity": "error",
        "column": "x",
    }
    for change in (
        {"rules": [bad_rule]},
        {"key": "z"},
        {"dataset": "d; DROP"},
        {"columns": {"k": {"type": "blob"}}},
    ):
        with pytest.raises(ContractError):
            parse_contract(base | change)


def test_circular_references_are_refused(cfg):
    customers = cfg.contracts["customers"]
    loop = rule(type="foreign_key", column="customer_id", references="transactions")
    changed = type(customers)("customers", "", "customer_id", customers.columns, (loop,))
    with pytest.raises(ContractError, match="Circular"):
        _ = cfg.with_overrides(contracts=cfg.contracts | {"customers": changed}).load_order


def test_values_in_rules_are_escaped():
    assert "'it\\'s'" in valid_when(rule(type="in_set", column="a", values=["it's"]))


def test_score_weighs_severity():
    results = [
        RuleResult(rule(type="not_null", column="a", dimension="completeness"), "quarantine", 100, 10),
        RuleResult(rule(type="not_null", column="b", severity="warning"), "warn", 100, 40),
    ]
    got = scores(results, {"critical": 3, "error": 2, "warning": 1})
    assert got == pytest.approx({"completeness": 90, "validity": 60, "overall": 80})


def test_limit_turns_bad_rows_into_a_stopped_batch():
    limited = rule(type="castable", column="a", max_failure_pct=5)
    assert RuleResult(limited, "quarantine", 100, 5).status == "FAIL"
    assert RuleResult(limited, "quarantine", 100, 6).status == "STOP"


def test_every_personal_column_is_masked_and_tagged(cfg):
    masked = " ".join(policies.table_policies(cfg))
    tagged = " ".join(policies.tags(cfg))
    for contract in cfg.contracts.values():
        for column in (c for c in contract.columns if c.pii):
            assert column.pii in policies.MASKS
            assert f"ALTER COLUMN {column.name} SET TAGS ('dqgov_pii' = '{column.pii}')" in tagged
            if contract.dataset == "customers":
                assert f"ALTER COLUMN {column.name} SET MASK" in masked


def test_access_model_is_least_privilege(cfg):
    grants = policies.load_access_model(cfg).grants
    held = {(g.group, g.target.rsplit("_", 1)[-1]) for g in grants if g.privilege == "SELECT"}
    assert ("dqgov_analysts", "gold") in held
    assert {s for group, s in held if group == "dqgov_analysts"} == {"gold"}
    assert {g.group for g in grants if g.target.endswith("quarantine")} == {"dqgov_stewards"}
    everyone = [g.target for g in grants if g.group == "account users" and g.privilege == "SELECT"]
    assert everyone == [cfg.table("gold", "quality_scorecard")]


def test_generator_is_repeatable(cfg, tmp_path):
    gen = replace(cfg.generator, customers=400, accounts=400, daily_transactions=1000)
    first, second = (SourceGenerator(gen, tmp_path / name).run() for name in "ab")
    assert json.dumps(first) == json.dumps(second)
    for file in (tmp_path / "a").rglob("*.csv"):
        assert file.read_bytes() == (tmp_path / "b" / file.relative_to(tmp_path / "a")).read_bytes()
