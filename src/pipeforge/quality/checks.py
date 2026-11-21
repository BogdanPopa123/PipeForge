"""Declarative data-quality checks.

A check function returns either
  {"predicate": "<SQL true for BAD rows>"}      -> row-level (can be quarantined), or
  {"passed": bool, "detail": str}                -> table-level.

Common options on every check: ``severity`` (fail | warn | quarantine, default fail),
``max_failed_pct`` (tolerated % of bad rows, default 0) and ``name``.
"""
from __future__ import annotations

from datetime import datetime, timezone

from ..errors import CheckFailed, ConfigError
from ..registry import check, get_check
from ..utils import parse_duration, sql_str


def _cols(c: dict) -> list[str]:
    cols = c.get("columns") or c.get("column")
    if not cols:
        raise ConfigError(f"check '{c.get('type')}' needs `column` or `columns`")
    return [cols] if isinstance(cols, str) else list(cols)


@check("not_null")
def not_null(engine, table, c):
    """Columns must not contain NULLs."""
    return {"predicate": " OR ".join(f"{col} IS NULL" for col in _cols(c))}


@check("unique")
def unique(engine, table, c):
    """Column (or column combination) must be unique."""
    cols = ", ".join(_cols(c))
    return {"predicate": f"({cols}) IN (SELECT {cols} FROM {table} GROUP BY {cols} HAVING COUNT(*) > 1)"}


@check("range")
def value_range(engine, table, c):
    """Numeric / date column must be within [min, max]."""
    col = _cols(c)[0]
    parts = []
    if c.get("min") is not None:
        parts.append(f"{col} < {sql_str(c['min'])}")
    if c.get("max") is not None:
        parts.append(f"{col} > {sql_str(c['max'])}")
    if not parts:
        raise ConfigError("range check needs `min` and/or `max`")
    return {"predicate": " OR ".join(parts)}


@check("accepted_values")
def accepted_values(engine, table, c):
    """Column must only contain the listed values."""
    col = _cols(c)[0]
    vals = ", ".join(sql_str(v) for v in c["values"])
    return {"predicate": f"{col} IS NOT NULL AND {col} NOT IN ({vals})"}


@check("regex")
def regex(engine, table, c):
    """String column must match a regular expression."""
    col = _cols(c)[0]
    return {"predicate": f"{col} IS NOT NULL AND NOT {engine.regex_match(col, c['pattern'])}"}


@check("expression")
def expression(engine, table, c):
    """Arbitrary SQL boolean that must hold for every row, e.g. `total = qty * price`."""
    return {"predicate": f"NOT COALESCE(({c['expr']}), FALSE)"}


@check("relationship")
def relationship(engine, table, c):
    """Foreign key: every value of `column` must exist in `to`.`field`."""
    col = _cols(c)[0]
    return {"predicate": f"{col} IS NOT NULL AND {col} NOT IN (SELECT {c.get('field', col)} FROM {c['to']})"}


@check("row_count")
def row_count(engine, table, c):
    """Table must have between `min` and `max` rows."""
    n = engine.count(table)
    ok = (c.get("min") is None or n >= c["min"]) and (c.get("max") is None or n <= c["max"])
    return {"passed": ok, "detail": f"rows={n} expected [{c.get('min', '-')}, {c.get('max', '-')}]"}


@check("freshness")
def freshness(engine, table, c):
    """Newest value of a timestamp column must be younger than `max_age` (e.g. 24h)."""
    col = _cols(c)[0]
    newest = engine.scalar(f"SELECT MAX({col}) AS m FROM {table}")
    if newest is None:
        return {"passed": False, "detail": "no rows"}
    if isinstance(newest, str):
        newest = datetime.fromisoformat(newest)
    if not isinstance(newest, datetime):
        newest = datetime.combine(newest, datetime.min.time())
    if newest.tzinfo is None:
        newest = newest.replace(tzinfo=timezone.utc)
    age = (datetime.now(timezone.utc) - newest).total_seconds()
    return {"passed": age <= parse_duration(c["max_age"]), "detail": f"newest={newest.isoformat()} age={age:.0f}s"}


@check("schema")
def schema(engine, table, c):
    """Required columns (list) or columns with types (mapping) must be present."""
    actual = {n.lower(): t.upper() for n, t in engine.columns(table)}
    expected = c["columns"]
    problems = []
    if isinstance(expected, dict):
        for n, t in expected.items():
            if n.lower() not in actual:
                problems.append(f"missing {n}")
            elif t and str(t).upper() not in actual[n.lower()]:
                problems.append(f"{n} is {actual[n.lower()]}, expected {t}")
    else:
        problems = [f"missing {n}" for n in expected if n.lower() not in actual]
    if c.get("strict"):
        extra = set(actual) - {str(n).lower() for n in expected}
        problems += [f"unexpected {n}" for n in sorted(extra)]
    return {"passed": not problems, "detail": "; ".join(problems) or "ok"}


@check("sql")
def custom_sql(engine, table, c):
    """Custom query that returns the number of violations (0 = pass). Use {table} placeholder."""
    n = engine.scalar(c["query"].replace("{table}", table)) or 0
    return {"passed": int(n) == 0, "detail": f"violations={n}", "failed_rows": int(n)}


def run_checks(ctx, table: str) -> list[dict]:
    """Evaluate all checks of ctx.step against `table`. Quarantines / raises as configured."""
    step, engine = ctx.step, ctx.engine
    if not step.checks:
        return []
    total = engine.count(table)
    results, quarantine, failures = [], [], []
    for i, c in enumerate(step.checks):
        if "type" not in c:
            raise ConfigError(f"Check #{i + 1} on step '{step.id}' has no `type`")
        severity = c.get("severity", "fail")
        if severity not in ("fail", "warn", "quarantine"):
            raise ConfigError(f"Invalid severity '{severity}' (fail | warn | quarantine)")
        target = c.get("columns") or c.get("column") or ""
        name = c.get("name") or f"{c['type']}({target if isinstance(target, str) else ','.join(target)})"
        out = get_check(c["type"]).fn(engine, table, c)
        res = {"name": name, "severity": severity, "total_rows": total}
        if "predicate" in out:
            bad = int(engine.scalar(f"SELECT COUNT(*) AS n FROM {table} WHERE {out['predicate']}") or 0)
            pct = 100.0 * bad / total if total else 0.0
            res.update(failed_rows=bad, passed=pct <= float(c.get("max_failed_pct", 0)),
                       detail=f"{bad}/{total} rows failed ({pct:.2f}%)")
            if severity == "quarantine" and bad:
                quarantine.append(out["predicate"])
        else:
            if severity == "quarantine":
                raise ConfigError(f"Check '{name}' is table-level and cannot use severity=quarantine")
            res.update(failed_rows=out.get("failed_rows"), passed=bool(out["passed"]), detail=out.get("detail", ""))
        results.append(res)
        ctx.store.save_check(ctx.run_id, ctx.cfg.name, step.id, res)
        if not res["passed"]:
            if severity == "fail":
                failures.append(f"{name}: {res['detail']}")
            else:
                ctx.log.warning(f"[{step.id}] check {name} -> {res['detail']} (severity={severity})")

    if quarantine:   # move bad rows aside, keep the good ones flowing
        bad_pred = " OR ".join(f"COALESCE(({p}), FALSE)" for p in quarantine)
        qpath = ctx.cfg.lake_path("quarantine", step.id)
        engine.sql(ctx.tmp("bad"), f"SELECT * FROM {table} WHERE {bad_pred}")
        engine.sql(ctx.tmp("good"), f"SELECT * FROM {table} WHERE NOT ({bad_pred})")
        n_bad = engine.count(ctx.tmp("bad"))
        engine.write_files(ctx.tmp("bad"), "parquet", qpath, mode="overwrite")
        engine.sql(table, f"SELECT * FROM {ctx.tmp('good')}")
        engine.drop(ctx.tmp("bad"))
        engine.drop(ctx.tmp("good"))
        ctx.metrics["quarantined_rows"] = n_bad
        ctx.log.warning(f"[{step.id}] quarantined {n_bad} rows -> {qpath}")
    if failures:
        raise CheckFailed(f"Quality checks failed on '{step.id}': " + " | ".join(failures))
    return results
