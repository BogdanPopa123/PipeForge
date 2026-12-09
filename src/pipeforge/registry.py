"""Plugin registry: every step type and quality check is a registered function.

Add your own with::

    from pipeforge import step

    @step("transform.my_thing")
    def my_thing(ctx):
        ctx.engine.sql(ctx.out, f"select * from {ctx.input()} where 1=1")
"""
from __future__ import annotations

import importlib
import importlib.util
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

from .errors import ConfigError


@dataclass
class StepSpec:
    name: str
    fn: Callable
    kind: str                       # source | transform | sink | ml
    doc: str = ""
    produces: bool = True           # False for sinks (no output relation)
    cacheable: bool = True          # False => always re-executed
    signature: Optional[Callable] = None  # extra fingerprint input (e.g. file mtimes)


@dataclass
class CheckSpec:
    name: str
    fn: Callable
    doc: str = ""


STEPS: dict[str, StepSpec] = {}
CHECKS: dict[str, CheckSpec] = {}


def step(name: str, *, produces: Optional[bool] = None, cacheable: bool = True,
         signature: Optional[Callable] = None):
    """Register a step type. ``name`` is ``<kind>.<name>``, e.g. ``source.csv``."""
    kind = name.split(".")[0]

    def deco(fn):
        STEPS[name] = StepSpec(
            name=name, fn=fn, kind=kind, doc=(fn.__doc__ or "").strip(),
            produces=(kind != "sink") if produces is None else produces,
            cacheable=cacheable, signature=signature,
        )
        return fn
    return deco


def check(name: str):
    """Register a data-quality check."""
    def deco(fn):
        CHECKS[name] = CheckSpec(name=name, fn=fn, doc=(fn.__doc__ or "").strip())
        return fn
    return deco


def get_step(name: str) -> StepSpec:
    load_builtins()
    if name not in STEPS:
        import difflib
        hint = difflib.get_close_matches(name, STEPS, n=3)
        raise ConfigError(f"Unknown step type '{name}'." + (f" Did you mean: {', '.join(hint)}?" if hint else
                          " Run `pf steps` to list available types."))
    return STEPS[name]


def get_check(name: str) -> CheckSpec:
    load_builtins()
    if name not in CHECKS:
        raise ConfigError(f"Unknown check '{name}'. Available: {', '.join(sorted(CHECKS))}")
    return CHECKS[name]


_loaded = False


def load_builtins() -> None:
    global _loaded
    if _loaded:
        return
    _loaded = True
    for mod in ("steps.sources", "steps.transforms", "steps.sinks", "steps.ml", "quality.checks"):
        importlib.import_module(f"pipeforge.{mod}")
    try:  # third-party packages can expose plugins via entry points
        from importlib.metadata import entry_points
        for ep in entry_points(group="pipeforge.plugins"):
            ep.load()
    except Exception:  # pragma: no cover
        pass


def load_plugins(paths: list[str], base_dir: Path) -> None:
    """Import user plugin files / modules so their @step / @check decorators run."""
    load_builtins()
    candidates: list[Any] = list(paths)
    auto = base_dir / "plugins"
    if auto.is_dir():
        candidates += sorted(str(p) for p in auto.glob("*.py") if not p.name.startswith("_"))
    for item in candidates:
        p = Path(item)
        if not p.is_absolute():
            p = base_dir / p
        if p.suffix == ".py" and p.exists():
            name = f"pf_plugin_{p.stem}_{abs(hash(str(p.resolve()))) % 10**8}"
            if name in sys.modules:
                continue
            spec = importlib.util.spec_from_file_location(name, p)
            module = importlib.util.module_from_spec(spec)
            sys.modules[name] = module
            spec.loader.exec_module(module)
        elif p.suffix == ".py":
            raise ConfigError(f"Plugin file not found: {p}")
        else:
            importlib.import_module(str(item))


def resolve_callable(ref: str, base_dir: Path) -> Callable:
    """'pkg.module:func' or 'path/to/file.py:func' -> callable."""
    if ":" not in ref:
        raise ConfigError(f"Callable must look like 'module:function' or 'file.py:function', got {ref!r}")
    target, func = ref.rsplit(":", 1)
    if target.endswith(".py"):
        p = Path(target)
        if not p.is_absolute():
            p = base_dir / p
        name = f"pf_callable_{p.stem}_{abs(hash(str(p.resolve()))) % 10**8}"
        if name not in sys.modules:
            spec = importlib.util.spec_from_file_location(name, p)
            module = importlib.util.module_from_spec(spec)
            sys.modules[name] = module
            spec.loader.exec_module(module)
        return getattr(sys.modules[name], func)
    return getattr(importlib.import_module(target), func)
