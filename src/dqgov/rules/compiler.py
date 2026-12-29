"""Turns record rules into Spark SQL conditions."""

from __future__ import annotations

from dqgov.rules.model import Rule

RAW = "_raw"  # struct holding the source text, before typing


def _text(value: object) -> str:
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def valid_when(rule: Rule) -> str:
    """SQL condition that is true for a good record.

    Every type except not_null passes when the value is missing, so an empty field is reported once,
    by the completeness rule, and not again by each validity rule on the same column.
    """
    col, p = rule.column, rule.params
    present = f"length(trim({RAW}.{col})) > 0"
    match rule.type:
        case "not_null":
            return f"coalesce({present}, false)"
        case "castable":
            return f"coalesce(NOT ({present}), true) OR {col} IS NOT NULL"
        case "regex":
            return f"coalesce({col} RLIKE {_text(p['pattern'])}, true)"
        case "in_set":
            return f"coalesce({col} IN ({', '.join(_text(v) for v in p['values'])}), true)"
        case "range":
            bounds = [f"{col} {op} {p[k]}" for k, op in (("min", ">="), ("max", "<=")) if k in p]
            return f"coalesce({' AND '.join(bounds)}, true)"
        case "expression":
            return f"coalesce({p['expression']}, true)"
        case "foreign_key":
            return f"{col} IS NULL OR {known_column(rule)}"
    raise ValueError(f"{rule.id}: {rule.type} is not a row condition")


def known_column(rule: Rule) -> str:
    return f"_known_{rule.id.lower()}"
