"""Engine contract. A step only talks to this interface, so it runs on any engine."""
from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Any, Optional


class Engine(ABC):
    name: str = "base"

    # ---- relations -------------------------------------------------------
    @abstractmethod
    def register(self, name: str, data: Any) -> None:
        """Create relation ``name`` from a pandas DataFrame / Arrow table."""

    @abstractmethod
    def sql(self, name: str, query: str, view: bool = False) -> None:
        """Create relation ``name`` as the result of ``query``."""

    @abstractmethod
    def read_files(self, name: str, fmt: str, path: str, options: Optional[dict] = None, view: bool = False) -> None:
        """Create relation ``name`` from csv / json / parquet files (path may be a glob or a directory)."""

    @abstractmethod
    def write_files(self, name: str, fmt: str, path: str, mode: str = "overwrite",
                    partition_by: Optional[list[str]] = None) -> None:
        """Write relation ``name`` as a dataset directory. mode: overwrite | append."""

    @abstractmethod
    def read_database(self, name: str, connection: str, table: Optional[str] = None, query: Optional[str] = None) -> None: ...

    @abstractmethod
    def write_database(self, name: str, connection: str, table: str, mode: str = "overwrite") -> None: ...

    # ---- inspection ------------------------------------------------------
    @abstractmethod
    def query(self, sql: str) -> list[dict]:
        """Run a query and return (small) results as a list of dicts."""

    @abstractmethod
    def to_pandas(self, name_or_sql: str, limit: Optional[int] = None): ...

    @abstractmethod
    def columns(self, name: str) -> list[tuple[str, str]]:
        """[(column, type), ...]"""

    @abstractmethod
    def exists(self, name: str) -> bool: ...

    @abstractmethod
    def drop(self, name: str) -> None: ...

    def scalar(self, sql: str) -> Any:
        rows = self.query(sql)
        return next(iter(rows[0].values())) if rows else None

    def count(self, name: str) -> int:
        return int(self.scalar(f"SELECT COUNT(*) AS n FROM {name}") or 0)

    def column_names(self, name: str) -> list[str]:
        return [c for c, _ in self.columns(name)]

    def close(self) -> None:  # pragma: no cover
        pass

    # ---- dialect helpers (keep step code engine-agnostic) ---------------
    def q(self, ident: str) -> str:
        return '"' + ident.replace('"', '""') + '"'

    def regex_match(self, col: str, pattern: str) -> str:
        return f"regexp_matches(CAST({col} AS STRING), '{pattern}')"

    def hash_expr(self, col: str) -> str:
        return f"sha256(CAST({col} AS STRING))"

    def is_numeric(self, type_name: str) -> bool:
        t = type_name.upper()
        return any(k in t for k in ("INT", "DOUBLE", "FLOAT", "DECIMAL", "REAL", "NUMERIC", "LONG", "SHORT"))

    def is_string(self, type_name: str) -> bool:
        t = type_name.upper()
        return "CHAR" in t or "STRING" in t or "TEXT" in t

    def epoch_expr(self, col: str) -> str:
        return f"epoch(CAST({col} AS TIMESTAMP))"
