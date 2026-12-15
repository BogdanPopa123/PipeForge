"""Execution engines. Same pipeline, different muscle."""
from __future__ import annotations

from ..errors import ConfigError
from .base import Engine


def create_engine(name: str, options: dict | None = None) -> Engine:
    options = options or {}
    if name == "duckdb":
        from .duckdb_engine import DuckDBEngine
        return DuckDBEngine(options)
    if name == "spark":
        from .spark_engine import SparkEngine
        return SparkEngine(options)
    raise ConfigError(f"Unknown engine '{name}'. Use 'duckdb' or 'spark'.")
