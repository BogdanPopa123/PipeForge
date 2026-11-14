"""Transform steps. SQL-first: every transform compiles to a SELECT run by the engine."""
from __future__ import annotations

from ..errors import ConfigError
from ..registry import step
from ..utils import snake_case, sql_str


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


