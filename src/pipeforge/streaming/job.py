"""Micro-batch stream processing with event-time windows, watermarks and exactly-once state.

Per micro-batch (all inside ONE transaction of the job's state database):
  1. read messages from the broker starting at the checkpointed offsets
  2. malformed payloads / rows failing quality checks -> dead-letter
  3. optional SQL transform over the batch
  4. append good rows to the raw sink (file name derived from the batch id => replay-safe)
  5. add rows to each window buffer; rows of already finalised windows are *late* and dropped
  6. watermark = min over partitions(max event time seen) - allowed lateness; windows ending before it are
     aggregated, written (again with a deterministic file name) and removed from the buffer
  7. store new offsets + batch id, COMMIT
A crash at any point rolls the state back; the batch is replayed and overwrites its own files.
"""
from __future__ import annotations

import json
import os
import signal
import time
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from pydantic import BaseModel, Field, PrivateAttr

from ..config import read_yaml
from ..engines.duckdb_engine import DuckDBEngine
from ..errors import ConfigError
from ..log import get_logger
from ..registry import get_check, load_plugins
from ..state import StateStore
from ..utils import check_ident, is_remote, parse_duration
from .broker import Broker, create_broker


class WindowConfig(BaseModel):
    name: str
    size: str = "1m"
    group_by: list[str] = Field(default_factory=list)
    metrics: dict[str, str]
    path: Optional[str] = None
    alert: Optional[dict[str, Any]] = None       # {where: "views > 100", topic: alerts}


class StreamConfig(BaseModel):
    name: str
    kind: str = "stream"
    description: str = ""
    broker: dict[str, Any] = Field(default_factory=lambda: {"type": "file"})
    source: dict[str, Any]
    event_time: str
    watermark: str = "10s"
    transform: Optional[str] = None
    checks: list[dict[str, Any]] = Field(default_factory=list)
    dead_letter: Optional[dict[str, Any]] = None  # {topic: x} or {path: dir}
    raw_sink: Optional[dict[str, Any]] = None     # {path, partition_by}
    windows: list[WindowConfig] = Field(default_factory=list)
    vars: dict[str, Any] = Field(default_factory=dict)
    lake: dict[str, Any] = Field(default_factory=lambda: {"root": "lake"})
    state_dir: str = ".pipeforge"
    plugins: list[str] = Field(default_factory=list)
    _base_dir: Path = PrivateAttr(default_factory=Path.cwd)

    def path(self, p: str) -> str:
        return p if (is_remote(p) or os.path.isabs(p)) else str((self._base_dir / p).resolve())


def load_stream_config(path: str, overrides: Optional[dict] = None) -> StreamConfig:
    raw, p = read_yaml(path, overrides)
    if raw.get("kind") != "stream":
        raise ConfigError(f"{p} is not a streaming job (missing `kind: stream`)")
    try:
        cfg = StreamConfig(**raw)
    except Exception as e:
        raise ConfigError(f"Invalid stream definition {p}:\n{e}") from e
    cfg._base_dir = p.parent
    check_ident(cfg.name, "job name")
    for w in cfg.windows:
        check_ident(w.name, "window name")
    return cfg


class StreamJob:
    def __init__(self, cfg: StreamConfig, broker: Optional[Broker] = None, store: Optional[StateStore] = None):
        self.cfg = cfg
        self.log = get_logger("pipeforge.stream")
        load_plugins(cfg.plugins, cfg._base_dir)
        self.broker = broker or create_broker(cfg.broker, cfg._base_dir)
        self.store = store or StateStore(cfg.path(cfg.state_dir))
        sdir = Path(cfg.path(cfg.state_dir)) / "stream"
        sdir.mkdir(parents=True, exist_ok=True)
        self.engine = DuckDBEngine({"database": str(sdir / f"{cfg.name}.duckdb")})
        self.topic = cfg.source["topic"]
        self.max_batch = int(cfg.source.get("max_batch", 5000))
        self.poll = parse_duration(cfg.source.get("poll_interval", "1s"))
        self.lateness = parse_duration(cfg.watermark)
        self._stop = False
        c = self.engine.cur
        c.execute("CREATE TABLE IF NOT EXISTS _offsets (part INTEGER PRIMARY KEY, next_offset BIGINT)")
        c.execute("CREATE TABLE IF NOT EXISTS _meta (key VARCHAR PRIMARY KEY, value VARCHAR)")
        ident = json.dumps({"broker": cfg.broker, "topic": self.topic}, sort_keys=True)
        known = self._meta("source_identity")
        if known is None:
            self._set_meta("source_identity", ident)
        elif known != ident:   # offsets of one broker/topic are meaningless on another
            self.engine.close()
            raise ConfigError(f"Stream job '{cfg.name}' has checkpointed state for a different broker/topic ({known}). "
                              f"Rename the job or delete {sdir / (cfg.name + '.duckdb')} to start from scratch.")

    # ---- state helpers ---------------------------------------------------
    def _meta(self, key: str, default=None):
        row = self.engine.cur.execute("SELECT value FROM _meta WHERE key = ?", [key]).fetchone()
        return row[0] if row else default

    def _set_meta(self, key: str, value) -> None:
        self.engine.cur.execute("INSERT OR REPLACE INTO _meta VALUES (?, ?)", [key, str(value)])

    def offsets(self) -> dict[int, int]:
        return {r[0]: r[1] for r in self.engine.cur.execute("SELECT part, next_offset FROM _offsets").fetchall()}

    def lag(self) -> int:
        offs = self.offsets()
        return sum(max(0, end - offs.get(p, 0)) for p, end in self.broker.end_offsets(self.topic).items())

    def _window_path(self, w: WindowConfig) -> str:
        return self.cfg.path(w.path or f"{self.cfg.lake.get('root', 'lake')}/gold/{self.cfg.name}/{w.name}")

    # ---- main loop -------------------------------------------------------
    def run(self, max_batches: Optional[int] = None, duration: Optional[float] = None,
            idle_exit: bool = False, drain: bool = False) -> dict:
        """Process micro-batches until stopped. idle_exit: stop when the topic is exhausted.
        drain: on exit, finalise all still-open windows (useful for demos and tests)."""
        totals = {"batches": 0, "rows_in": 0, "rows_ok": 0, "rows_dead": 0, "rows_late": 0, "windows_emitted": 0}
        t_end = time.time() + duration if duration else None
        try:
            signal.signal(signal.SIGINT, lambda *_: setattr(self, "_stop", True))
        except ValueError:
            pass  # not in main thread
        self.log.info(f"Stream job '{self.cfg.name}' consuming topic '{self.topic}' (watermark {self.cfg.watermark})")
        while not self._stop:
            if (max_batches and totals["batches"] >= max_batches) or (t_end and time.time() >= t_end):
                break
            msgs = self.broker.read(self.topic, self.offsets(), self.max_batch, timeout=self.poll)
            if not msgs:
                if idle_exit:
                    break
                continue
            stats = self.process_batch(msgs)
            totals["batches"] += 1
            for k in ("rows_in", "rows_ok", "rows_dead", "rows_late", "windows_emitted"):
                totals[k] += stats[k]
        if drain:
            totals["windows_emitted"] += self.flush_windows()
        self.log.info(f"Stream job '{self.cfg.name}' stopped: {totals}")
        return totals

    def process_batch(self, msgs) -> dict:
        e, cfg, cur = self.engine, self.cfg, self.engine.cur
        t0 = time.time()
        batch_id = int(self._meta("batch_id", 0)) + 1
        prev_wm = self._meta("watermark")
        dead: list[dict] = []
        rows = []
        for m in msgs:
            if isinstance(m.value, dict):
                rows.append({**m.value, "_partition": m.partition})
            else:
                dead.append({"reason": "malformed_json", "payload": m.raw})
        cur.execute("BEGIN")
        try:
            n_ok = n_late = emitted = 0
            alerts: list[tuple[str, dict]] = []
            if rows:
                e.register("batch_p", pd.DataFrame(rows))
                if cfg.event_time not in e.column_names("batch_p"):
                    raise ConfigError(f"event_time column '{cfg.event_time}' not found in messages")
                typ = dict(e.columns("batch_p"))[cfg.event_time]
                et = (f"epoch_ms(CAST({cfg.event_time} AS BIGINT))" if e.is_numeric(typ)
                      else f"TRY_CAST({cfg.event_time} AS TIMESTAMP)")
                part_max = json.loads(self._meta("partition_max_event_time", "{}"))
                for r in e.query(f"SELECT _partition AS p, CAST(MAX({et}) AS VARCHAR) AS m FROM batch_p GROUP BY 1"):
                    if r["m"]:
                        part_max[str(r["p"])] = max(r["m"], part_max.get(str(r["p"]), ""))
                self._set_meta("partition_max_event_time", json.dumps(part_max))
                e.sql("batch", "SELECT * EXCLUDE (_partition) FROM batch_p", view=True)
                src = "batch"
                if cfg.transform:
                    e.sql("batch_t", cfg.transform)
                    src = "batch_t"
                bad = [f"({et}) IS NULL"]
                for c in cfg.checks:
                    out = get_check(c["type"]).fn(e, src, c)
                    if "predicate" not in out:
                        raise ConfigError(f"Stream checks must be row-level; '{c['type']}' is table-level")
                    bad.append(f"COALESCE(({out['predicate']}), FALSE)")
                bad_pred = " OR ".join(bad)
                for rec in json.loads(e.to_pandas(f"SELECT * FROM {src} WHERE {bad_pred}").to_json(orient="records", date_format="iso")):
                    dead.append({"reason": "failed_checks", "payload": json.dumps(rec)})
                e.sql("events", f"SELECT *, {et} AS _event_time, CAST({et} AS DATE) AS event_date FROM {src} WHERE NOT ({bad_pred})")
                n_ok = e.count("events")
                if n_ok:
                    if cfg.raw_sink:
                        self._write("SELECT * FROM events", cfg.path(cfg.raw_sink["path"]), batch_id,
                                    cfg.raw_sink.get("partition_by"))
                    # Watermark = slowest partition's newest event - allowed lateness. Taking the minimum
                    # across partitions keeps a fast partition from declaring a slow one's events late.
                    if part_max:
                        wm = pd.Timestamp(min(part_max.values())) - pd.Timedelta(seconds=self.lateness)
                        if prev_wm:
                            wm = max(wm, pd.Timestamp(prev_wm))          # watermarks never move backwards
                        self._set_meta("watermark", wm)
                    wm = self._meta("watermark")
                    for w in cfg.windows if wm else []:
                        late, n = self._feed_window(w, prev_wm, wm, batch_id, alerts)
                        n_late = max(n_late, late)
                        emitted += n
            nxt: dict[int, int] = {}
            for m in msgs:
                nxt[m.partition] = max(nxt.get(m.partition, 0), m.offset + 1)
            for part, off in nxt.items():
                cur.execute("INSERT OR REPLACE INTO _offsets VALUES (?, ?)", [part, off])
            self._set_meta("batch_id", batch_id)
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise
        self._dead_letter(dead, batch_id)
        for topic, rec in alerts:
            self.broker.produce(topic, rec)
        self.broker.flush()
        stats = {"batch_id": batch_id, "rows_in": len(msgs), "rows_ok": n_ok, "rows_dead": len(dead),
                 "rows_late": n_late, "windows_emitted": emitted, "lag": self.lag(),
                 "duration": round(time.time() - t0, 4), "watermark": self._meta("watermark")}
        self.store.save_stream_batch(cfg.name, stats)
        self.log.info(f"  batch {batch_id:>5}: in={stats['rows_in']:<6} ok={n_ok:<6} dead={len(dead):<4} late={n_late:<4} "
                      f"windows={emitted:<4} lag={stats['lag']:<6} {stats['duration'] * 1000:.0f}ms")
        return stats

    # ---- windows ---------------------------------------------------------
    @staticmethod
    def _ts(v):
        return pd.Timestamp(v).to_pydatetime() if v else None

    def _feed_window(self, w: WindowConfig, prev_wm, wm, batch_id: int, alerts: list) -> tuple[int, int]:
        e, cur = self.engine, self.engine.cur
        size = int(parse_duration(w.size))
        buf = f"buf_{w.name}"
        bucket = f"time_bucket(INTERVAL '{size} seconds', _event_time)"
        late_pred = (f"{bucket} + INTERVAL '{size} seconds' <= TIMESTAMP '{prev_wm}'" if prev_wm else "FALSE")
        n_late = int(e.scalar(f"SELECT COUNT(*) AS n FROM events WHERE {late_pred}") or 0)
        fresh = f"SELECT *, {bucket} AS window_start FROM events WHERE NOT ({late_pred})"
        if e.exists(buf):
            cur.execute(f"INSERT INTO {buf} BY NAME {fresh}")
        else:
            cur.execute(f"CREATE TABLE {buf} AS {fresh}")
        return n_late, self._emit(w, f"window_start + INTERVAL '{size} seconds' <= TIMESTAMP '{wm}'", batch_id, alerts)

    def _emit(self, w: WindowConfig, closed_pred: str, batch_id, alerts: Optional[list]) -> int:
        e, cur = self.engine, self.engine.cur
        buf, size = f"buf_{w.name}", int(parse_duration(w.size))
        if not e.exists(buf):
            return 0
        groups = "".join(f", {g}" for g in w.group_by)
        metrics = ", ".join(f"{expr} AS {name}" for name, expr in w.metrics.items())
        e.sql("win_out", f"SELECT window_start, window_start + INTERVAL '{size} seconds' AS window_end{groups}, {metrics} "
                         f"FROM {buf} WHERE {closed_pred} GROUP BY window_start{groups}")
        n = e.count("win_out")
        if n:
            self._write("SELECT * FROM win_out", self._window_path(w), batch_id, None)
            if w.alert and alerts is not None:
                hits = e.to_pandas(f"SELECT * FROM win_out WHERE {w.alert['where']}")
                for rec in json.loads(hits.to_json(orient="records", date_format="iso")):
                    alerts.append((w.alert.get("topic", f"{self.cfg.name}_alerts"), {"window": w.name, **rec}))
            cur.execute(f"DELETE FROM {buf} WHERE {closed_pred}")
        return n

    def flush_windows(self) -> int:
        """Finalise every open window regardless of the watermark."""
        cur, total = self.engine.cur, 0
        batch_id = f"{int(self._meta('batch_id', 0))}-final"
        cur.execute("BEGIN")
        try:
            for w in self.cfg.windows:
                total += self._emit(w, "TRUE", batch_id, None)
            cur.execute("COMMIT")
        except Exception:
            cur.execute("ROLLBACK")
            raise
        return total

    # ---- io --------------------------------------------------------------
    def _write(self, query: str, path: str, batch_id, partition_by) -> None:
        """Deterministic file names: replaying a batch overwrites its previous (uncommitted) output."""
        Path(path).mkdir(parents=True, exist_ok=True)
        if partition_by:
            self.engine.cur.execute(
                f"COPY ({query}) TO '{path}' (FORMAT PARQUET, PARTITION_BY ({', '.join(partition_by)}), "
                f"FILENAME_PATTERN 'batch-{batch_id}-{{i}}', OVERWRITE_OR_IGNORE)")
        else:
            self.engine.cur.execute(f"COPY ({query}) TO '{path}/batch-{batch_id}.parquet' (FORMAT PARQUET)")

    def _dead_letter(self, dead: list[dict], batch_id: int) -> None:
        if not dead:
            return
        dl = self.cfg.dead_letter or {"path": f"{self.cfg.lake.get('root', 'lake')}/quarantine/{self.cfg.name}/dead_letter"}
        if dl.get("topic"):
            for rec in dead:
                self.broker.produce(dl["topic"], rec)
        else:
            path = Path(self.cfg.path(dl["path"]))
            path.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(dead).to_json(path / f"batch-{batch_id}.json", orient="records", lines=True)

    def close(self) -> None:
        self.engine.close()
        self.broker.close()
