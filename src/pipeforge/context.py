"""What a step function receives."""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from .config import PipelineConfig, StepConfig
from .engines.base import Engine
from .errors import ConfigError
from .state import StateStore

_MISSING = object()


@dataclass
class StepContext:
    cfg: PipelineConfig
    step: StepConfig
    engine: Engine
    store: StateStore
    run_id: str
    log: logging.Logger
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def out(self) -> str:
        """Name of the relation this step must create."""
        return self.step.id

    @property
    def params(self) -> dict[str, Any]:
        return self.step.params

    @property
    def inputs(self) -> list[str]:
        return self.step.inputs or []

    def input(self, i: int = 0) -> str:
        if len(self.inputs) <= i:
            raise ConfigError(f"Step '{self.step.id}' ({self.step.type}) needs an input: add `input: <step id>`")
        return self.inputs[i]

    def param(self, key: str, default: Any = _MISSING) -> Any:
        if key in self.params:
            return self.params[key]
        if default is _MISSING:
            raise ConfigError(f"Step '{self.step.id}' ({self.step.type}) is missing required parameter '{key}'")
        return default

    def path(self, p: str) -> str:
        return self.cfg.path(p)

    def tmp(self, suffix: str = "tmp") -> str:
        return f"__{self.step.id}_{suffix}"
