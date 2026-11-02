"""Logging setup (rich console)."""
from __future__ import annotations

import logging

from rich.console import Console
from rich.logging import RichHandler

console = Console()
_configured = False


def get_logger(name: str = "pipeforge") -> logging.Logger:
    global _configured
    if not _configured:
        handler = RichHandler(console=console, show_path=False, rich_tracebacks=False, markup=False)
        handler.setFormatter(logging.Formatter("%(message)s", datefmt="%H:%M:%S"))
        root = logging.getLogger("pipeforge")
        root.addHandler(handler)
        root.setLevel(logging.INFO)
        root.propagate = False
        _configured = True
    return logging.getLogger(name)
