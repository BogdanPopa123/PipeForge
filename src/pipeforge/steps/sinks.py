"""Sink steps: deliver a relation somewhere. Sinks create no relation of their own."""
from __future__ import annotations

import os

from ..errors import ConfigError
from ..registry import step
from ..utils import is_remote


def _write_files(ctx, fmt: str) -> dict:
    e, src = ctx.engine, ctx.input()
    path = ctx.path(ctx.param("path"))
    mode = ctx.param("mode", "overwrite")
    part = ctx.params.get("partition_by")
    part = [part] if isinstance(part, str) else part
    rows = e.count(src)
    if mode == "merge":
        keys = ctx.param("keys")
        keys = [keys] if isinstance(keys, str) else keys
        exists = is_remote(path) or (os.path.isdir(path) and any(os.scandir(path)))
        if exists:
            old, merged = ctx.tmp("old"), ctx.tmp("merged")
            e.read_files(old, fmt, path)
            cols = e.column_names(src)
            missing = [c for c in cols if c not in e.column_names(old)]
            if missing:
                raise ConfigError(f"[{ctx.step.id}] merge target lacks columns {missing}; use mode: overwrite once")
            sel = ", ".join(e.q(c) for c in cols)
            on = " AND ".join(f"n.{k} = o.{k}" for k in keys)
            e.sql(merged, f"SELECT {sel} FROM {src} UNION ALL SELECT {sel} FROM {old} o "
                          f"WHERE NOT EXISTS (SELECT 1 FROM {src} n WHERE {on})")
            total = e.count(merged)
            e.write_files(merged, fmt, path, "overwrite", part)
            e.drop(old)
            e.drop(merged)
            return {"rows": rows, "rows_total": total, "path": path}
        mode = "overwrite"
    if mode not in ("overwrite", "append"):
        raise ConfigError(f"[{ctx.step.id}] mode must be overwrite | append | merge")
    e.write_files(src, fmt, path, mode, part)
    return {"rows": rows, "path": path}


@step("sink.parquet")
def sink_parquet(ctx):
    """Write a Parquet dataset. Params: path, mode (overwrite|append|merge), partition_by, keys (for merge = upsert)."""
    return _write_files(ctx, "parquet")


@step("sink.csv")
def sink_csv(ctx):
    """Write CSV. Params: path, mode, partition_by."""
    return _write_files(ctx, "csv")


@step("sink.json")
def sink_json(ctx):
    """Write newline-delimited JSON. Params: path, mode."""
    return _write_files(ctx, "json")


@step("sink.database")
def sink_database(ctx):
    """Load into Postgres / MySQL / SQLite / DuckDB file. Params: connection, table, mode (overwrite|append)."""
    src = ctx.input()
    conn = ctx.param("connection")
    if not is_remote(conn) and not conn.startswith(("postgres", "mysql")):
        conn = ctx.path(conn[len("sqlite:///"):]) if conn.startswith("sqlite:///") else ctx.path(conn)
        os.makedirs(os.path.dirname(conn), exist_ok=True)
    ctx.engine.write_database(src, conn, ctx.param("table"), ctx.param("mode", "overwrite"))
    return {"rows": ctx.engine.count(src)}


@step("sink.topic", cacheable=False)
def sink_topic(ctx):
    """Publish every row as a JSON message. Params: topic, broker: {type: file|kafka, ...}, key (column)."""
    from ..streaming.broker import create_broker
    import json
    broker = create_broker(ctx.param("broker", {"type": "file"}), ctx.cfg.base_dir)
    key = ctx.params.get("key")
    df = ctx.engine.to_pandas(ctx.input())
    try:
        for rec in json.loads(df.to_json(orient="records", date_format="iso")):
            broker.produce(ctx.param("topic"), rec, key=str(rec[key]) if key else None)
        broker.flush()
    finally:
        broker.close()
    return {"rows": len(df)}


@step("sink.console", cacheable=False)
def sink_console(ctx):
    """Print a preview. Params: limit (default 10)."""
    from rich.table import Table
    from ..log import console
    df = ctx.engine.to_pandas(ctx.input(), limit=int(ctx.param("limit", 10)))
    table = Table(title=ctx.input(), header_style="bold")
    for c in df.columns:
        table.add_column(str(c))
    for row in df.itertuples(index=False):
        table.add_row(*[str(v) for v in row])
    console.print(table)
    return {"rows": ctx.engine.count(ctx.input())}
