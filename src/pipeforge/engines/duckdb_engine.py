"""DuckDB engine: zero-infra, vectorised, out-of-core. The default for laptops and hackathons."""
from __future__ import annotations

import os
import threading
import uuid
from pathlib import Path
from typing import Any, Optional

import duckdb

from ..errors import StepError
from ..utils import is_remote, rmtree, sql_str
from .base import Engine

_EXT = {"csv": "csv", "json": "json", "parquet": "parquet"}


def _lit(path: str) -> str:
    return path.replace("'", "''")


class DuckDBEngine(Engine):
    name = "duckdb"

    def __init__(self, options: Optional[dict] = None):
        options = options or {}
        self._db = duckdb.connect(options.get("database", ":memory:"))
        self._local = threading.local()
        if options.get("threads"):
            self._db.execute(f"SET threads TO {int(options['threads'])}")
        if options.get("memory_limit"):
            self._db.execute(f"SET memory_limit = '{options['memory_limit']}'")

    @property
    def cur(self) -> duckdb.DuckDBPyConnection:
        """One cursor per thread: steps of the same DAG level run in parallel."""
        c = getattr(self._local, "cur", None)
        if c is None:
            c = self._local.cur = self._db.cursor()
        return c

    # ---- relations -------------------------------------------------------
    def register(self, name: str, data: Any) -> None:
        tmp = f"__reg_{uuid.uuid4().hex[:8]}"
        self.cur.register(tmp, data)
        try:
            self.cur.execute(f"CREATE OR REPLACE TABLE {name} AS SELECT * FROM {tmp}")
        finally:
            self.cur.unregister(tmp)

    def sql(self, name: str, query: str, view: bool = False) -> None:
        self.drop(name)
        kind = "VIEW" if view else "TABLE"
        self.cur.execute(f"CREATE {kind} {name} AS {query.strip().rstrip(';')}")

    def _scan(self, fmt: str, path: str, options: Optional[dict]) -> str:
        if fmt not in _EXT:
            raise StepError(f"Unsupported file format '{fmt}' (csv, json, parquet)")
        if not is_remote(path) and os.path.isdir(path):
            path = f"{path}/**/*.{_EXT[fmt]}"
        opts = dict(options or {})
        opts.setdefault("union_by_name", True)
        if fmt == "parquet":
            opts.setdefault("hive_partitioning", True)
        fn = {"csv": "read_csv", "json": "read_json_auto", "parquet": "read_parquet"}[fmt]
        args = "".join(f", {k} = {sql_str(v)}" for k, v in opts.items())
        return f"{fn}('{_lit(path)}'{args})"

    def read_files(self, name, fmt, path, options=None, view=False):
        try:
            self.sql(name, f"SELECT * FROM {self._scan(fmt, path, options)}", view=view)
        except duckdb.IOException as e:
            raise StepError(f"Cannot read {fmt} from {path}: {e}") from e

    def write_files(self, name, fmt, path, mode="overwrite", partition_by=None):
        if fmt not in _EXT:
            raise StepError(f"Unsupported file format '{fmt}'")
        fmt_opt = {"csv": "FORMAT CSV, HEADER", "json": "FORMAT JSON", "parquet": "FORMAT PARQUET"}[fmt]
        remote = is_remote(path)
        target = path
        if mode == "overwrite" and not remote:
            target = f"{path}.__tmp_{uuid.uuid4().hex[:6]}"   # write aside, then swap: readers never see half a dataset
        if not remote:
            Path(target).mkdir(parents=True, exist_ok=True)
        # Object stores have no atomic directory swap: an overwrite there re-uses fixed file names
        # (files are replaced in place; partitions that no longer exist are left behind).
        fixed = remote and mode == "overwrite"
        if partition_by:
            cols = ", ".join(partition_by)
            extra = ", OVERWRITE_OR_IGNORE" if fixed else (", APPEND" if mode == "append" else "")
            pattern = "part-{i}" if fixed else "part-{uuid}"
            self.cur.execute(f"COPY (SELECT * FROM {name}) TO '{_lit(target)}' "
                             f"({fmt_opt}, PARTITION_BY ({cols}), FILENAME_PATTERN '{pattern}'{extra})")
        else:
            file = f"{target}/part-{'0' if fixed else uuid.uuid4().hex}.{_EXT[fmt]}"
            self.cur.execute(f"COPY (SELECT * FROM {name}) TO '{_lit(file)}' ({fmt_opt})")
        if target != path:
            rmtree(path)
            os.replace(target, path)


    # ---- inspection ------------------------------------------------------
    def query(self, sql: str) -> list[dict]:
        cur = self.cur.execute(sql)
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def to_pandas(self, name_or_sql: str, limit: Optional[int] = None):
        q = name_or_sql if " " in name_or_sql.strip() else f"SELECT * FROM {name_or_sql}"
        if limit:
            q = f"SELECT * FROM ({q}) LIMIT {int(limit)}"
        return self.cur.execute(q).df()

    def columns(self, name: str) -> list[tuple[str, str]]:
        return [(r[0], r[1]) for r in self.cur.execute(f"DESCRIBE {name}").fetchall()]

    def exists(self, name: str) -> bool:
        return bool(self.cur.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = ? AND table_catalog NOT IN ('src','dst')",
            [name]).fetchall())

    def drop(self, name: str) -> None:
        row = self.cur.execute(
            "SELECT table_type FROM information_schema.tables WHERE table_name = ? AND table_schema = 'main'", [name]).fetchone()
        if row:
            self.cur.execute(f"DROP {'VIEW' if row[0] == 'VIEW' else 'TABLE'} IF EXISTS {name}")

    def close(self) -> None:
        try:
            self._db.close()
        except Exception:  # pragma: no cover
            pass
