class PipeForgeError(Exception):
    """Base error."""


class ConfigError(PipeForgeError):
    """Invalid pipeline definition."""


class StepError(PipeForgeError):
    """A step failed at runtime."""


class CheckFailed(PipeForgeError):
    """A data quality check with severity=fail did not pass."""
