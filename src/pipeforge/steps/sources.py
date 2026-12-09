"""Source steps: bring data into the engine as relation ``ctx.out``."""
from __future__ import annotations

import glob
import os
import uuid

import pandas as pd

from ..errors import ConfigError, StepError
from ..registry import resolve_callable, step
from ..utils import is_remote, sha, sql_str

_FMT = {".csv": "csv", ".tsv": "csv", ".txt": "csv", ".json": "json", ".jsonl": "json", ".ndjson": "json",
        ".parquet": "parquet", ".pq": "parquet"}


def _file_signature(step_cfg, cfg) -> str:
    """Fingerprint of the input files (name, size, mtime) so new data invalidates the cache."""
    path = cfg.path(step_cfg.params.get("path", ""))
    if is_remote(path):
        return uuid.uuid4().hex   # cannot stat remote data cheaply: always re-read
    files = []
    if os.path.isdir(path):
        for root, _, names in os.walk(path):
            files += [os.path.join(root, n) for n in names]
    else:
        files = glob.glob(path, recursive=True)
    return sha(sorted((f, os.path.getsize(f), os.stat(f).st_mtime_ns) for f in files))


def detect_format(path: str) -> str:
    probe = path
    if os.path.isdir(path):
        inside = [f for f in glob.glob(f"{path}/**/*", recursive=True) if os.path.isfile(f)]
        probe = inside[0] if inside else path
    ext = os.path.splitext(probe.split("*")[-1] if "*" in probe and not os.path.splitext(probe)[1] else probe)[1].lower()
    if ext not in _FMT:
        raise ConfigError(f"Cannot detect file format of '{path}'. Set `format: csv|json|parquet`.")
    return _FMT[ext]


def _finish_source(ctx, raw: str) -> dict:
    """Shared post-processing: incremental filter, column selection, limit, metadata."""
    e, p = ctx.engine, ctx.params
    where, metrics = [], {}
    inc = p.get("incremental")
    if inc:
        col = inc["column"] if isinstance(inc, dict) else inc
        wm = ctx.store.get_watermark(ctx.cfg.name, ctx.step.id)
        if wm is not None:
            where.append(f"{col} > {sql_str(wm)}")
        metrics["watermark_before"] = wm
    if p.get("where"):
        where.append(f"({p['where']})")
    cols = ", ".join(p["columns"]) if p.get("columns") else "*"
    if p.get("add_metadata"):
        cols += f", CURRENT_TIMESTAMP AS _ingested_at, {sql_str(ctx.run_id)} AS _run_id"
    sql = f"SELECT {cols} FROM {raw}" + (f" WHERE {' AND '.join(where)}" if where else "")
    if p.get("limit"):
        sql += f" LIMIT {int(p['limit'])}"
    e.sql(ctx.out, sql)
    e.drop(raw)
    if inc:
        new = e.scalar(f"SELECT MAX({col}) AS m FROM {ctx.out}")
        if new is not None:
            ctx.store.set_watermark(ctx.cfg.name, ctx.step.id, new)
            metrics["watermark_after"] = str(new)
    return metrics


def _read(ctx, fmt: str | None) -> dict:
    path = ctx.path(ctx.param("path"))
    fmt = fmt or ctx.param("format", None) or detect_format(path)
    if not is_remote(path) and not os.path.isdir(path) and not glob.glob(path, recursive=True):
        raise StepError(f"No files match '{path}'")
    opts = dict(ctx.param("options", {}))
    if fmt == "csv" and path.endswith(".tsv"):
        opts.setdefault("delim", "\t")
    ctx.engine.read_files(ctx.tmp("raw"), fmt, path, opts, view=True)
    return _finish_source(ctx, ctx.tmp("raw"))


@step("source.file", signature=_file_signature)
def source_file(ctx):
    """Read csv / json / parquet (format auto-detected). Params: path (file, glob or dir), format, options,
    columns, where, limit, add_metadata, incremental: {column}."""
    return _read(ctx, None)


@step("source.csv", signature=_file_signature)
def source_csv(ctx):
    """Read CSV files. Params: path, options (delim, header, ...), incremental."""
    return _read(ctx, "csv")


@step("source.json", signature=_file_signature)
def source_json(ctx):
    """Read JSON / NDJSON files (nested structures are kept as structs). Params: path, options."""
    return _read(ctx, "json")


@step("source.parquet", signature=_file_signature)
def source_parquet(ctx):
    """Read Parquet files or a (hive-partitioned) dataset directory. Params: path."""
    return _read(ctx, "parquet")


@step("source.inline")
def source_inline(ctx):
    """Rows written directly in the YAML (`rows: [{a: 1}, ...]`). Handy for lookup tables and tests."""
    ctx.engine.register(ctx.out, pd.DataFrame(ctx.param("rows")))


@step("source.generate")
def source_generate(ctx):
    """Synthetic data. Params: dataset (ecommerce.orders|customers|products, clickstream.events), rows, seed, dirty."""
    from ..datagen import generate
    kwargs = {k: ctx.params[k] for k in ("rows", "seed", "dirty") if k in ctx.params}
    ctx.engine.register(ctx.out, generate(ctx.param("dataset"), **kwargs))


@step("source.python", cacheable=False)
def source_python(ctx):
    """Call your own function returning a pandas DataFrame. Params: callable ('file.py:func'), kwargs."""
    fn = resolve_callable(ctx.param("callable"), ctx.cfg.base_dir)
    ctx.engine.register(ctx.out, fn(**ctx.param("kwargs", {})))


@step("source.database", cacheable=False)
def source_database(ctx):
    """Read from Postgres / MySQL / SQLite / DuckDB. Params: connection (URL or file), table or
    query (reference tables as src.<table>), incremental."""
    ctx.engine.read_database(ctx.tmp("raw"), ctx.param("connection"), ctx.param("table", None), ctx.param("query", None))
    return _finish_source(ctx, ctx.tmp("raw"))


def _dig(obj, path):
    for part in (path.split(".") if path else []):
        obj = obj[part] if isinstance(obj, dict) else obj[int(part)]
    return obj


@step("source.http", cacheable=False)
def source_http(ctx):
    """Pull records from a REST API. Params: url, method, headers, params, json, records_path ('data.items'),
    timeout, pagination: {type: page|offset|next_url, param, start, size_param, size, next_path, max_pages}."""
    import requests
    p = ctx.params
    url, records_path = ctx.param("url"), p.get("records_path", "")
    query = dict(p.get("params") or {})
    pag = p.get("pagination") or {}
    kind, max_pages = pag.get("type"), int(pag.get("max_pages", 50))
    size = int(pag.get("size", 100))
    if kind in ("page", "offset") and pag.get("size_param"):
        query[pag["size_param"]] = size
    cursor = int(pag.get("start", 1 if kind == "page" else 0))
    records, session = [], requests.Session()
    for page in range(max_pages if kind else 1):
        if kind in ("page", "offset"):
            query[pag.get("param", kind)] = cursor
        resp = session.request(p.get("method", "GET"), url, headers=p.get("headers"), params=query,
                               json=p.get("json"), timeout=float(p.get("timeout", 30)))
        if resp.status_code >= 400:
            raise StepError(f"HTTP {resp.status_code} from {url}: {resp.text[:200]}")
        body = resp.json()
        chunk = _dig(body, records_path)
        chunk = chunk if isinstance(chunk, list) else [chunk]
        records += chunk
        if kind == "page":
            cursor += 1
        elif kind == "offset":
            cursor += size
        elif kind == "next_url":
            try:
                url = _dig(body, pag.get("next_path", "next"))
            except (KeyError, IndexError, TypeError):
                url = None
            query = {}
            if not url:
                break
        if not chunk or (kind in ("page", "offset") and len(chunk) < size and pag.get("size_param")):
            break
    if not records:
        raise StepError(f"API {url} returned no records (records_path='{records_path}')")
    ctx.engine.register(ctx.tmp("raw"), pd.json_normalize(records, sep="_"))
    out = _finish_source(ctx, ctx.tmp("raw"))
    out["pages"] = page + 1
    return out


@step("source.topic", cacheable=False)
def source_topic(ctx):
    """Drain new messages from a message-broker topic (Kafka or the built-in file broker) as a batch.
    Params: topic, broker: {type: file|kafka, ...}, max_messages. Offsets are checkpointed in the state store."""
    from ..streaming.broker import create_broker
    topic = ctx.param("topic")
    broker = create_broker(ctx.param("broker", {"type": "file"}), ctx.cfg.base_dir)
    try:
        key = f"topic:{topic}"
        import json
        offsets = json.loads(ctx.store.get_watermark(ctx.cfg.name, key) or "{}")
        offsets = {int(k): v for k, v in offsets.items()}
        msgs = broker.read(topic, offsets, int(ctx.param("max_messages", 100_000)), timeout=float(ctx.param("timeout", 2)))
        rows = [m.value for m in msgs if isinstance(m.value, dict)]
        cols = ctx.param("columns", None)
        ctx.engine.register(ctx.out, pd.DataFrame(rows, columns=cols) if (rows or cols) else pd.DataFrame({"_empty": pd.Series(dtype="int64")}))
        for m in msgs:
            offsets[m.partition] = m.offset + 1
        ctx.store.set_watermark(ctx.cfg.name, key, json.dumps(offsets))
        return {"messages": len(msgs)}
    finally:
        broker.close()
