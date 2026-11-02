"""PipeForge - plug-and-play end-to-end data pipelines."""
__version__ = "1.0.0"

from .config import PipelineConfig, load_config  # noqa: F401
from .registry import check, step  # noqa: F401
from .runner import Runner  # noqa: F401
