"""Column profiling in a single SQL pass (works on both engines)."""
from __future__ import annotations

from ..engines.base import Engine


def _scalar(t: str) -> bool:
    t = t.upper()
    return not any(k in t for k in ("STRUCT", "LIST", "MAP", "ARRAY", "[]", "BLOB", "JSON", "UNION"))


def profile(engine: Engine, table: str) -> list[dict]:
    """Per column: type, null %, approx distinct, min, max, mean (numeric)."""
    cols = engine.columns(table)
    parts = ["COUNT(*) AS n"]
    for i, (c, t) in enumerate(cols):
        q = engine.q(c)
        parts.append(f"COUNT({q}) AS c{i}_nn")
        if _scalar(t):
            parts.append(f"approx_count_distinct({q}) AS c{i}_nd")
            parts.append(f"CAST(MIN({q}) AS STRING) AS c{i}_min")
            parts.append(f"CAST(MAX({q}) AS STRING) AS c{i}_max")
        if engine.is_numeric(t):
            parts.append(f"AVG(CAST({q} AS DOUBLE)) AS c{i}_avg")
    row = engine.query(f"SELECT {', '.join(parts)} FROM {table}")[0]
    n = row["n"] or 0
    out = []
    for i, (c, t) in enumerate(cols):
        nn = row[f"c{i}_nn"] or 0
        nd = row.get(f"c{i}_nd")
        out.append({
            "column": c, "type": t, "rows": n, "nulls": n - nn,
            "null_pct": round(100.0 * (n - nn) / n, 2) if n else 0.0,
            "distinct": min(nd, nn) if nd is not None else None,
            "unique": bool(nd is not None and n and nn == n and nd >= 0.98 * n),
            "min": row.get(f"c{i}_min"), "max": row.get(f"c{i}_max"),
            "mean": round(row[f"c{i}_avg"], 4) if row.get(f"c{i}_avg") is not None else None,
        })
    return out
