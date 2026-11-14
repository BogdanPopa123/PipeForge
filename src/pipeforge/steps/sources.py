"""Source steps: bring data into the engine as relation ``ctx.out``."""
from __future__ import annotations

import glob
import os
import uuid

import pandas as pd

from ..errors import ConfigError, StepError
from ..registry import step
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


