"""Transform steps. SQL-first so that the same definition runs on DuckDB and Spark."""
from __future__ import annotations

import os
from datetime import datetime

from ..errors import ConfigError
from ..registry import resolve_callable, step
from ..utils import is_remote, parse_duration, snake_case, sql_str


def _list(v) -> list:
    return [] if v is None else ([v] if isinstance(v, str) else list(v))


@step("transform.sql")
def transform_sql(ctx):
    """Any SELECT statement; reference other steps by id. Params: sql."""
    ctx.engine.sql(ctx.out, ctx.param("sql"))


@step("transform.clean")
def transform_clean(ctx):
    """One-stop cleaning. Params (all optional): rename_snake_case (default true), trim (default true),
    null_values: ['N/A', '-'], lower / upper: [cols], cast: {col: type}, fill: {col: value},
    drop_null: [cols], dedupe: true | [key cols], order_by (which duplicate to keep), drop: [cols]."""
    e, p = ctx.engine, ctx.params
    src = ctx.input()
    rename, trim = p.get("rename_snake_case", True), p.get("trim", True)
    lower, upper, drop = set(_list(p.get("lower"))), set(_list(p.get("upper"))), set(_list(p.get("drop")))
    cast, fill, nulls = p.get("cast") or {}, p.get("fill") or {}, _list(p.get("null_values"))
    exprs, names = [], []
    for col, typ in e.columns(src):
        new = snake_case(col) if rename else col
        if new in drop or col in drop:
            continue
        x = e.q(col)
        if e.is_string(typ):
            if trim:
                x = f"NULLIF(TRIM({x}), '')"
            for nv in nulls:
                x = f"NULLIF({x}, {sql_str(nv)})"
            if new in lower:
                x = f"LOWER({x})"
            if new in upper:
                x = f"UPPER({x})"
        if new in cast:
            x = f"TRY_CAST({x} AS {cast[new]})"
        if new in fill:
            x = f"COALESCE({x}, {sql_str(fill[new])})"
        exprs.append(f"{x} AS {new}")
        names.append(new)
    if len(set(names)) != len(names):
        raise ConfigError(f"[{ctx.step.id}] column names collide after snake_case renaming: {names}")
    sql = f"SELECT {', '.join(exprs)} FROM {src}"
    drop_null = _list(p.get("drop_null"))
    if drop_null:
        sql = f"SELECT * FROM ({sql}) t WHERE " + " AND ".join(f"{c} IS NOT NULL" for c in drop_null)
    dedupe = p.get("dedupe")
    if dedupe is True:
        sql = f"SELECT DISTINCT * FROM ({sql}) t"
    elif dedupe:
        keys = ", ".join(_list(dedupe))
        order = p.get("order_by") or keys
        sql = (f"SELECT {', '.join(names)} FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY {order}) AS _rn "
               f"FROM ({sql}) t) d WHERE _rn = 1")
    before = e.count(src)
    e.sql(ctx.out, sql)
    return {"rows_in": before, "rows_removed": before - e.count(ctx.out)}


@step("transform.dedupe")
def transform_dedupe(ctx):
    """Keep one row per key. Params: keys, order_by (e.g. 'updated_at DESC' keeps the latest)."""
    e, src = ctx.engine, ctx.input()
    keys = ", ".join(_list(ctx.param("keys")))
    cols = ", ".join(e.q(c) for c in e.column_names(src))
    e.sql(ctx.out, f"SELECT {cols} FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY {keys} "
                   f"ORDER BY {ctx.param('order_by', keys)}) AS _rn FROM {src}) d WHERE _rn = 1")


@step("transform.join")
def transform_join(ctx):
    """Join two steps without writing SQL. Params: left, right, on: [cols], how (inner|left|right|full)."""
    e = ctx.engine
    left, right = ctx.param("left"), ctx.param("right")
    on, how = _list(ctx.param("on")), ctx.param("how", "inner").upper()
    lcols = e.column_names(left)
    rcols = [c for c in e.column_names(right) if c not in lcols]
    sel = ", ".join([f"l.{e.q(c)}" for c in lcols] + [f"r.{e.q(c)}" for c in rcols])
    cond = " AND ".join(f"l.{c} = r.{c}" for c in on)
    e.sql(ctx.out, f"SELECT {sel} FROM {left} l {how} JOIN {right} r ON {cond}")


@step("transform.aggregate")
def transform_aggregate(ctx):
    """Group and aggregate. Params: group_by: [cols or exprs], metrics: {name: 'sum(x)'}, where, having."""
    src = ctx.input()
    groups = _list(ctx.param("group_by", []))
    metrics = ctx.param("metrics")
    sel = groups + [f"{expr} AS {name}" for name, expr in metrics.items()]
    sql = f"SELECT {', '.join(sel)} FROM {src}"
    if ctx.params.get("where"):
        sql += f" WHERE {ctx.params['where']}"
    if groups:
        sql += " GROUP BY " + ", ".join(str(i + 1) for i in range(len(groups)))
    if ctx.params.get("having"):
        sql += f" HAVING {ctx.params['having']}"
    ctx.engine.sql(ctx.out, sql)


@step("transform.union")
def transform_union(ctx):
    """UNION ALL of all inputs on their common columns."""
    e = ctx.engine
    if len(ctx.inputs) < 2:
        raise ConfigError(f"[{ctx.step.id}] transform.union needs at least two inputs")
    common = [c for c in e.column_names(ctx.inputs[0]) if all(c in e.column_names(i) for i in ctx.inputs[1:])]
    cols = ", ".join(e.q(c) for c in common)
    e.sql(ctx.out, " UNION ALL ".join(f"SELECT {cols} FROM {i}" for i in ctx.inputs))


@step("transform.python", cacheable=False)
def transform_python(ctx):
    """Escape hatch: your function gets the inputs as pandas DataFrames and returns one.
    Params: callable ('file.py:func'), kwargs."""
    fn = resolve_callable(ctx.param("callable"), ctx.cfg.base_dir)
    frames = [ctx.engine.to_pandas(i) for i in ctx.inputs]
    ctx.engine.register(ctx.out, fn(*frames, **ctx.param("kwargs", {})))


@step("transform.mask")
def transform_mask(ctx):
    """PII protection (GDPR): Params: columns: {col: hash | redact | null | partial | drop}."""
    e, src = ctx.engine, ctx.input()
    rules = ctx.param("columns")
    exprs = []
    for col in e.column_names(src):
        rule, c = rules.get(col), e.q(col)
        if rule is None:
            exprs.append(c)
        elif rule == "hash":
            exprs.append(f"{e.hash_expr(c)} AS {col}")       # pseudonymisation: joins still work
        elif rule == "redact":
            exprs.append(f"CASE WHEN {c} IS NULL THEN NULL ELSE '***' END AS {col}")
        elif rule == "null":
            exprs.append(f"CAST(NULL AS STRING) AS {col}")
        elif rule == "partial":
            exprs.append(f"CONCAT(SUBSTR(CAST({c} AS STRING), 1, 2), '***') AS {col}")
        elif rule != "drop":
            raise ConfigError(f"Unknown mask rule '{rule}' for column {col}")
    e.sql(ctx.out, f"SELECT {', '.join(exprs)} FROM {src}")


@step("transform.sessionize")
def transform_sessionize(ctx):
    """Assign session ids to an event log: a new session starts after `gap` of inactivity.
    Params: user (column), ts (column), gap (default 30m)."""
    e, src = ctx.engine, ctx.input()
    user, ts = ctx.param("user"), ctx.param("ts")
    gap = parse_duration(ctx.param("gap", "30m"))
    cols = ", ".join(e.q(c) for c in e.column_names(src))
    w = f"(PARTITION BY {user} ORDER BY {ts})"
    e.sql(ctx.out, f"""
        SELECT {cols},
               CONCAT(CAST({user} AS STRING), '-', CAST(SUM(_new) OVER (PARTITION BY {user} ORDER BY {ts}
                      ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS STRING)) AS session_id
        FROM (SELECT *, CASE WHEN LAG({ts}) OVER {w} IS NULL
                              OR {e.epoch_expr(ts)} - {e.epoch_expr(f'LAG({ts}) OVER {w}')} > {gap}
                         THEN 1 ELSE 0 END AS _new FROM {src}) s""")


@step("transform.scd2", cacheable=False)
def transform_scd2(ctx):
    """Slowly Changing Dimension type 2: keeps full history of changes.
    Params: keys: [cols], track: [cols] (default: all non-key columns).
    Adds valid_from, valid_to, is_current. History lives in this step's lake output."""
    e, src = ctx.engine, ctx.input()
    keys = _list(ctx.param("keys"))
    cols = e.column_names(src)
    track = _list(ctx.params.get("track")) or [c for c in cols if c not in keys]
    now = f"CAST('{datetime.now().isoformat(sep=' ', timespec='seconds')}' AS TIMESTAMP)"
    h = "md5(concat_ws('|', " + ", ".join(f"COALESCE(CAST({c} AS STRING), '')" for c in track) + "))"
    sel = ", ".join(cols)
    inc, prev, chg = ctx.tmp("inc"), ctx.tmp("prev"), ctx.tmp("chg")
    e.sql(inc, f"SELECT {sel}, {h} AS _hash FROM {src}")
    path = ctx.cfg.lake_path(ctx.step.layer or "_staging", ctx.step.id)
    has_prev = is_remote(path) or os.path.isdir(path)
    if has_prev:
        try:
            e.read_files(prev, "parquet", path)
        except Exception:  # noqa: BLE001 - first run on remote storage
            has_prev = False
    if not has_prev:
        e.sql(ctx.out, f"SELECT {sel}, _hash, {now} AS valid_from, CAST(NULL AS TIMESTAMP) AS valid_to, "
                       f"TRUE AS is_current FROM {inc}")
        e.drop(inc)
        return {"new_versions": e.count(ctx.out), "closed_versions": 0}
    on = " AND ".join(f"i.{k} = p.{k}" for k in keys)
    e.sql(chg, f"SELECT {', '.join('i.' + c for c in cols)}, i._hash FROM {inc} i LEFT JOIN "
               f"(SELECT * FROM {prev} WHERE is_current) p ON {on} WHERE p.{keys[0]} IS NULL OR p._hash <> i._hash")
    closing = f"p.is_current AND EXISTS (SELECT 1 FROM {chg} i WHERE {on})"
    e.sql(ctx.out, f"""
        SELECT {', '.join('p.' + c for c in cols)}, p._hash, p.valid_from,
               CASE WHEN {closing} THEN {now} ELSE p.valid_to END AS valid_to,
               CASE WHEN {closing} THEN FALSE ELSE p.is_current END AS is_current
        FROM {prev} p
        UNION ALL
        SELECT {sel}, _hash, {now}, CAST(NULL AS TIMESTAMP), TRUE FROM {chg}""")
    n_new = e.count(chg)
    closed = int(e.scalar(f"SELECT COUNT(*) AS n FROM {prev} p WHERE {closing}") or 0)
    for t in (inc, prev, chg):
        e.drop(t)
    return {"new_versions": n_new, "closed_versions": closed}
