"""Lake catalog: discover the tables in the medallion lake and expose them as SQL views."""
from __future__ import annotations

import os
from pathlib import Path

from .engines.duckdb_engine import DuckDBEngine

LAYERS = ("bronze", "silver", "gold", "quarantine", "_staging")


def list_tables(lake_root: str | Path) -> list[dict]:
    """[{layer, pipeline, name, path, files, bytes, qualified}] for every parquet dataset in the lake."""
    root = Path(lake_root)
    out, seen = [], set()
    for layer in LAYERS:
        if not (root / layer).is_dir():
            continue
        for pipe in sorted(p for p in (root / layer).iterdir() if p.is_dir()):
            for tbl in sorted(t for t in pipe.iterdir() if t.is_dir() and "__tmp_" not in t.name):
                files = list(tbl.rglob("*.parquet"))
                if not files:
                    continue
                schema = layer.strip("_")
                name = tbl.name if (schema, tbl.name) not in seen else f"{pipe.name}__{tbl.name}"
                seen.add((schema, name))
                out.append({"layer": layer, "pipeline": pipe.name, "name": tbl.name, "path": str(tbl),
                            "files": len(files), "bytes": sum(f.stat().st_size for f in files),
                            "modified": max(f.stat().st_mtime for f in files),
                            "qualified": f"{schema}.{name}"})
    return out


def open_lake(lake_root: str | Path) -> tuple[DuckDBEngine, list[dict]]:
    """In-memory DuckDB with one view per lake table: gold.<table>, silver.<table>, ..."""
    engine = DuckDBEngine()
    tables = list_tables(lake_root)
    for t in tables:
        schema = t["qualified"].split(".")[0]
        engine.cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        engine.cur.execute(f"CREATE OR REPLACE VIEW {t['qualified']} AS SELECT * FROM "
                           f"read_parquet('{t['path']}/**/*.parquet', union_by_name=true, hive_partitioning=true)")
    return engine, tables


def find_project(start: str | Path = ".") -> Path:
    """Project dir = PF_PROJECT or the nearest dir (downwards one level too) holding .pipeforge/."""
    if os.environ.get("PF_PROJECT"):
        return Path(os.environ["PF_PROJECT"]).resolve()
    p = Path(start).resolve()
    if (p / ".pipeforge").is_dir() or (p / "lake").is_dir():
        return p
    for child in sorted(p.glob("*/.pipeforge")) + sorted(p.glob("*/*/.pipeforge")):
        return child.parent
    return p
