"""Dependency graph: inference from SQL, cycle detection, topological levels."""
from __future__ import annotations

import re
from typing import Any, Iterable

from .config import PipelineConfig
from .errors import ConfigError

_SQL_KEYS = {"sql", "query", "left", "right", "where"}


def _strings(obj: Any, key: str = "") -> Iterable[str]:
    if isinstance(obj, str) and key in _SQL_KEYS:
        yield obj
    elif isinstance(obj, dict):
        for k, v in obj.items():
            yield from _strings(v, k)
    elif isinstance(obj, list):
        for v in obj:
            yield from _strings(v, key)


def build_dag(cfg: PipelineConfig) -> dict[str, list[str]]:
    """Return {step_id: [upstream ids]}. When `inputs` is omitted it is inferred from the
    step's SQL (any other step id used as a table name) - and written back to the step."""
    ids = [s.id for s in cfg.steps if s.enabled]
    idset = set(ids)
    deps: dict[str, list[str]] = {}
    for s in cfg.steps:
        if not s.enabled:
            continue
        if s.inputs is None:
            text = "\n".join(_strings(s.params))
            found = [i for i in ids if i != s.id and re.search(rf"(?<![\w.]){re.escape(i)}(?!\w)", text)]
            s.inputs = found
        ups = list(s.inputs)
        for c in s.checks:           # relationship checks depend on the referenced table
            if c.get("to") and c["to"] not in ups and c["to"] != s.id:
                ups.append(c["to"])
        for u in ups:
            if u not in idset:
                raise ConfigError(f"Step '{s.id}' depends on unknown or disabled step '{u}'")
        deps[s.id] = ups
    topo_levels(deps)
    return deps


def topo_levels(deps: dict[str, list[str]]) -> list[list[str]]:
    """Kahn's algorithm, grouped in levels; every level can run in parallel."""
    remaining = {k: set(v) for k, v in deps.items()}
    levels: list[list[str]] = []
    while remaining:
        ready = [k for k, v in remaining.items() if not v]
        if not ready:
            raise ConfigError(f"Dependency cycle between steps: {', '.join(sorted(remaining))}")
        levels.append(ready)
        for k in ready:
            del remaining[k]
        for v in remaining.values():
            v.difference_update(ready)
    return levels


def ancestors(deps: dict[str, list[str]], targets: Iterable[str]) -> set[str]:
    out: set[str] = set()
    stack = list(targets)
    while stack:
        t = stack.pop()
        if t not in deps:
            raise ConfigError(f"Unknown step '{t}'")
        if t not in out:
            out.add(t)
            stack.extend(deps[t])
    return out


def to_mermaid(cfg: PipelineConfig, statuses: dict[str, str] | None = None) -> str:
    deps = build_dag(cfg)
    lines = ["flowchart LR"]
    shape = {"source": ("[(", ")]"), "sink": ("[/", "/]"), "ml": ("{{", "}}")}
    for s in cfg.steps:
        if s.id not in deps:
            continue
        l, r = shape.get(s.type.split(".")[0], ("[", "]"))
        label = f"{s.id}<br/><small>{s.type}</small>"
        lines.append(f'  {s.id}{l}"{label}"{r}')
        cls = (statuses or {}).get(s.id) or s.layer
        if cls:
            lines.append(f"  class {s.id} {cls}")
    for k, ups in deps.items():
        for u in ups:
            lines.append(f"  {u} --> {k}")
    lines += ["  classDef bronze fill:#cd7f32,color:#fff", "  classDef silver fill:#9aa0a6,color:#fff",
              "  classDef gold fill:#d4a017,color:#fff", "  classDef failed fill:#c0392b,color:#fff",
              "  classDef success fill:#27ae60,color:#fff", "  classDef cached fill:#2980b9,color:#fff",
              "  classDef skipped fill:#7f8c8d,color:#fff"]
    return "\n".join(lines)
