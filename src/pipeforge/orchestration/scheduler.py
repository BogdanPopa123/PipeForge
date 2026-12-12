"""Built-in scheduler: run a pipeline on a cron expression or fixed interval. No infrastructure needed."""
from __future__ import annotations

import time
from datetime import datetime
from typing import Optional

from ..config import load_config
from ..log import get_logger
from ..runner import Runner
from ..utils import parse_duration


def schedule(path: str, cron: Optional[str] = None, every: Optional[str] = None, max_runs: Optional[int] = None,
             overrides: Optional[dict] = None) -> int:
    """Blocks; returns number of runs executed. Config is reloaded each run so edits are picked up."""
    from croniter import croniter
    log = get_logger("pipeforge.schedule")
    cfg = load_config(path, overrides)
    cron = cron or (None if every else cfg.schedule)
    if not cron and not every:
        raise ValueError("No schedule: pass --cron / --every or set `schedule:` in the pipeline file")
    runs = 0
    while max_runs is None or runs < max_runs:
        if cron:
            nxt = croniter(cron, datetime.now()).get_next(datetime)
            wait = (nxt - datetime.now()).total_seconds()
            log.info(f"Next run of '{cfg.name}' at {nxt:%Y-%m-%d %H:%M:%S}")
        else:
            wait = parse_duration(every) if runs else 0
        try:
            time.sleep(max(0, wait))
        except KeyboardInterrupt:
            break
        runner = None
        try:
            runner = Runner(load_config(path, overrides))
            runner.run(trigger="schedule")
        except KeyboardInterrupt:
            break
        except Exception as e:  # noqa: BLE001 - the scheduler must survive a broken run
            log.error(f"Scheduled run crashed: {e}")
        finally:
            if runner:
                runner.close()
        runs += 1
    return runs
