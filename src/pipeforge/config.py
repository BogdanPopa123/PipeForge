"""YAML pipeline definition -> validated config objects."""
from __future__ import annotations

import os
import re
from datetime import date, datetime
from pathlib import Path
from typing import Any, Literal, Optional

import yaml
from pydantic import BaseModel, Field, PrivateAttr, model_validator

from .errors import ConfigError
from .utils import IDENT, is_remote

_VAR = re.compile(r"\$\{([^}]+)\}")
_STEP_FIELDS = {"id", "type", "inputs", "params", "checks", "layer", "materialize", "retries",
                "retry_delay", "enabled", "description", "cache"}


def _lookup(token: str, variables: dict) -> Any:
    token = token.strip()
    if token.startswith("env:"):
        parts = token.split(":", 2)
        val = os.environ.get(parts[1], parts[2] if len(parts) > 2 else None)
        if val is None:
            raise ConfigError(f"Environment variable '{parts[1]}' is not set (used as ${{{token}}})")
        return val
    if token == "today":
        return date.today().isoformat()
    if token == "now":
        return datetime.now().isoformat(timespec="seconds")
    cur: Any = variables
    for part in token.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            raise ConfigError(f"Unknown variable '${{{token}}}'. Define it under `vars:` or pass --var {token}=...")
    return cur


def interpolate(obj: Any, variables: dict) -> Any:
    """Replace ${var}, ${env:NAME:default}, ${today}, ${now} recursively."""
    if isinstance(obj, dict):
        return {k: interpolate(v, variables) for k, v in obj.items()}
    if isinstance(obj, list):
        return [interpolate(v, variables) for v in obj]
    if isinstance(obj, str):
        whole = _VAR.fullmatch(obj.strip())
        if whole:
            return _lookup(whole.group(1), variables)
        return _VAR.sub(lambda m: str(_lookup(m.group(1), variables)), obj)
    return obj


RESERVED = set("""all analyse analyze and any array as asc asymmetric both case cast check collate column constraint create
default deferrable desc describe distinct do else end except false fetch for foreign from group having in
initially intersect into lambda lateral leading limit not null offset on only or order pivot pivot_longer
pivot_wider placing primary qualify references returning select show some summarize symmetric table then to
trailing true union unique unpivot using variadic when where window with""".split())


class StepConfig(BaseModel):
    id: str
    type: str
    inputs: Optional[list[str]] = None
    params: dict[str, Any] = Field(default_factory=dict)
    checks: list[dict[str, Any]] = Field(default_factory=list)
    layer: Optional[Literal["bronze", "silver", "gold"]] = None
    materialize: bool = True
    retries: int = 0
    retry_delay: float = 1.0
    enabled: bool = True
    cache: bool = True
    description: str = ""

    @model_validator(mode="before")
    @classmethod
    def _shorthand(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        # (RESERVED above = DuckDB's reserved keywords)
        # YAML 1.1 reads the bare keys on/off/yes/no as booleans: `on: [id]` must stay a join key
        data = {({True: "on", False: "off"}[k] if isinstance(k, bool) else k): v for k, v in data.items()}
        params = dict(data.get("params") or {})
        if "input" in data:
            v = data.pop("input")
            data.setdefault("inputs", [v] if isinstance(v, str) else list(v))
        for key in [k for k in data if k not in _STEP_FIELDS]:
            params[key] = data.pop(key)   # any unknown key is a step parameter
        data["params"] = params
        return data

    @model_validator(mode="after")
    def _valid(self):
        if not IDENT.match(self.id):
            raise ValueError(f"step id '{self.id}' must be a valid identifier (letters, digits, _)")
        if self.id.lower() in RESERVED:
            raise ValueError(f"step id '{self.id}' is a reserved SQL keyword - rename it (e.g. '{self.id}_tbl')")
        return self


class LakeConfig(BaseModel):
    root: str = "lake"


class PipelineConfig(BaseModel):
    name: str
    kind: Literal["batch"] = "batch"
    description: str = ""
    engine: str = "duckdb"
    engine_options: dict[str, Any] = Field(default_factory=dict)
    vars: dict[str, Any] = Field(default_factory=dict)
    lake: LakeConfig = Field(default_factory=LakeConfig)
    state_dir: str = ".pipeforge"
    models_dir: str = "models"
    plugins: list[str] = Field(default_factory=list)
    max_workers: int = 4
    schedule: Optional[str] = None
    on_failure: Optional[dict[str, Any]] = None
    on_success: Optional[dict[str, Any]] = None
    steps: list[StepConfig]

    _base_dir: Path = PrivateAttr(default_factory=Path.cwd)
    _source_file: Optional[Path] = PrivateAttr(default=None)

    @model_validator(mode="after")
    def _valid(self):
        if not IDENT.match(self.name):
            raise ValueError(f"pipeline name '{self.name}' must be a valid identifier")
        seen = set()
        for s in self.steps:
            if s.id in seen:
                raise ValueError(f"duplicate step id '{s.id}'")
            seen.add(s.id)
        return self

    # ---- paths -----------------------------------------------------------
    @property
    def base_dir(self) -> Path:
        return self._base_dir

    def path(self, p: str | Path) -> str:
        """Resolve a path relative to the pipeline file."""
        p = str(p)
        if is_remote(p) or os.path.isabs(p):
            return p
        return str((self._base_dir / p).resolve())

    @property
    def lake_root(self) -> str:
        return self.path(self.lake.root)

    def lake_path(self, layer: str, name: str, pipeline: Optional[str] = None) -> str:
        return f"{self.lake_root}/{layer}/{pipeline or self.name}/{name}"

    @property
    def state_path(self) -> str:
        return self.path(self.state_dir)

    def step(self, step_id: str) -> StepConfig:
        for s in self.steps:
            if s.id == step_id:
                return s
        raise ConfigError(f"No step '{step_id}' in pipeline '{self.name}'")


def read_yaml(path: str | Path, overrides: Optional[dict] = None) -> tuple[dict, Path]:
    p = Path(path)
    if not p.exists():
        raise ConfigError(f"Pipeline file not found: {p}")
    try:
        raw = yaml.safe_load(p.read_text()) or {}
    except yaml.YAMLError as e:
        raise ConfigError(f"Invalid YAML in {p}: {e}") from e
    if not isinstance(raw, dict):
        raise ConfigError(f"{p}: top level must be a mapping")
    variables = dict(raw.get("vars") or {})
    variables.update(overrides or {})
    variables = interpolate(variables, variables)
    raw["vars"] = variables
    raw = interpolate(raw, variables)
    return raw, p.resolve()


def load_config(path: str | Path, overrides: Optional[dict] = None) -> PipelineConfig:
    """Load and validate a batch pipeline YAML file."""
    raw, p = read_yaml(path, overrides)
    if raw.get("kind", "batch") != "batch":
        raise ConfigError(f"{p} is a '{raw.get('kind')}' definition; use `pf stream` for streaming jobs")
    try:
        cfg = PipelineConfig(**raw)
    except Exception as e:
        raise ConfigError(f"Invalid pipeline definition {p}:\n{e}") from e
    cfg._base_dir = p.parent
    cfg._source_file = p
    return cfg
