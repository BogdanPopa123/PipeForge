"""Synthetic event producer (clickstream) for demos, tests and load generation."""
from __future__ import annotations

import time

import numpy as np

from ..datagen import click_event
from .broker import Broker


def produce_events(broker: Broker, topic: str, total: int = 1000, rate: float = 0, seed: int = 42,
                   dirty: bool = True, start_ms: int | None = None, virtual_rate: float = 100.0) -> int:
    """Send `total` click events.

    rate > 0  : real time, `rate` events/second, event time = wall clock.
    rate == 0 : as fast as possible; event time advances virtually at `virtual_rate` events/second
                (so 60 000 events at virtual_rate=100 span ten minutes of event time).
    """
    rng = np.random.default_rng(seed)
    t0 = start_ms if start_ms is not None else int(time.time() * 1000)
    began = time.time()
    for i in range(total):
        now_ms = int(time.time() * 1000) if rate > 0 else int(t0 + i * 1000.0 / virtual_rate)
        ev = click_event(rng, i, now_ms, dirty)
        if dirty and i % 997 == 996:
            broker.produce(topic, "{this is not json", key=None)      # poison pill
        else:
            broker.produce(topic, ev, key=str(ev["user_id"]))
        if rate > 0:
            sleep = began + (i + 1) / rate - time.time()
            if sleep > 0:
                time.sleep(sleep)
    broker.flush()
    return total
