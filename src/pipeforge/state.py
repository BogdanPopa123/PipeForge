"""SQLite state store: runs, step runs, check results, cache index, watermarks, models, stream metrics."""
from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any, Optional

from .utils import now_iso

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
  run_id TEXT PRIMARY KEY, pipeline TEXT, status TEXT, engine TEXT, trigger TEXT,
  started_at TEXT, ended_at TEXT, duration REAL, error TEXT);
CREATE TABLE IF NOT EXISTS step_runs (
  run_id TEXT, step_id TEXT, type TEXT, layer TEXT, status TEXT, started_at TEXT, ended_at TEXT,
  duration REAL, rows INTEGER, fingerprint TEXT, attempts INTEGER, error TEXT, metrics TEXT,
  PRIMARY KEY (run_id, step_id));
CREATE TABLE IF NOT EXISTS check_results (
  run_id TEXT, pipeline TEXT, step_id TEXT, check_name TEXT, severity TEXT, passed INTEGER,
  failed_rows INTEGER, total_rows INTEGER, detail TEXT, ts TEXT);
CREATE TABLE IF NOT EXISTS materializations (
  pipeline TEXT, step_id TEXT, fingerprint TEXT, path TEXT, rows INTEGER, created_at TEXT,
  PRIMARY KEY (pipeline, step_id));
CREATE TABLE IF NOT EXISTS watermarks (
  pipeline TEXT, key TEXT, value TEXT, updated_at TEXT, PRIMARY KEY (pipeline, key));
CREATE TABLE IF NOT EXISTS models (
  name TEXT, version INTEGER, path TEXT, task TEXT, metrics TEXT, created_at TEXT,
  PRIMARY KEY (name, version));
CREATE TABLE IF NOT EXISTS stream_batches (
  job TEXT, batch_id INTEGER, ts TEXT, rows_in INTEGER, rows_ok INTEGER, rows_dead INTEGER,
  rows_late INTEGER, windows_emitted INTEGER, lag INTEGER, duration REAL, watermark TEXT);
"""


class StateStore:
    def __init__(self, state_dir: str | Path):
        self.dir = Path(state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "state.db"
        self._lock = threading.RLock()
        self._con = sqlite3.connect(self.path, check_same_thread=False, timeout=30)
        self._con.row_factory = sqlite3.Row
        with self._lock:
            self._con.execute("PRAGMA journal_mode=WAL")
            self._con.executescript(SCHEMA)
            self._con.commit()

    # ---- low level -------------------------------------------------------
    def execute(self, sql: str, params: tuple = ()) -> None:
        with self._lock:
            self._con.execute(sql, params)
            self._con.commit()

    def query(self, sql: str, params: tuple = ()) -> list[dict]:
        with self._lock:
            return [dict(r) for r in self._con.execute(sql, params).fetchall()]

    def close(self) -> None:
        with self._lock:
            self._con.close()

    # ---- runs ------------------------------------------------------------
    def start_run(self, run_id: str, pipeline: str, engine: str, trigger: str) -> None:
        self.execute("INSERT INTO runs VALUES (?,?,?,?,?,?,?,?,?)",
                     (run_id, pipeline, "running", engine, trigger, now_iso(), None, None, None))

    def end_run(self, run_id: str, status: str, duration: float, error: Optional[str] = None) -> None:
        self.execute("UPDATE runs SET status=?, ended_at=?, duration=?, error=? WHERE run_id=?",
                     (status, now_iso(), duration, error, run_id))

    def save_step(self, run_id: str, rec: dict) -> None:
        self.execute(
            "INSERT OR REPLACE INTO step_runs VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (run_id, rec["step_id"], rec.get("type"), rec.get("layer"), rec["status"], rec.get("started_at"),
             rec.get("ended_at"), rec.get("duration"), rec.get("rows"), rec.get("fingerprint"),
             rec.get("attempts", 1), rec.get("error"), json.dumps(rec.get("metrics") or {}, default=str)))

    def runs(self, pipeline: Optional[str] = None, limit: int = 20) -> list[dict]:
        if pipeline:
            return self.query("SELECT * FROM runs WHERE pipeline=? ORDER BY started_at DESC LIMIT ?", (pipeline, limit))
        return self.query("SELECT * FROM runs ORDER BY started_at DESC LIMIT ?", (limit,))

    def last_run(self, pipeline: str, status: Optional[str] = None) -> Optional[dict]:
        rows = self.runs(pipeline, 50)
        for r in rows:
            if status is None or r["status"] == status:
                return r
        return None

    def step_runs(self, run_id: str) -> list[dict]:
        rows = self.query("SELECT * FROM step_runs WHERE run_id=? ORDER BY started_at", (run_id,))
        for r in rows:
            r["metrics"] = json.loads(r["metrics"] or "{}")
        return rows

    # ---- checks ----------------------------------------------------------
    def save_check(self, run_id: str, pipeline: str, step_id: str, res: dict) -> None:
        self.execute("INSERT INTO check_results VALUES (?,?,?,?,?,?,?,?,?,?)",
                     (run_id, pipeline, step_id, res["name"], res["severity"], int(res["passed"]),
                      res.get("failed_rows"), res.get("total_rows"), res.get("detail"), now_iso()))

    def checks(self, run_id: Optional[str] = None, limit: int = 500) -> list[dict]:
        if run_id:
            return self.query("SELECT * FROM check_results WHERE run_id=? ORDER BY ts", (run_id,))
        return self.query("SELECT * FROM check_results ORDER BY ts DESC LIMIT ?", (limit,))

    # ---- cache index -----------------------------------------------------
    def get_materialization(self, pipeline: str, step_id: str) -> Optional[dict]:
        rows = self.query("SELECT * FROM materializations WHERE pipeline=? AND step_id=?", (pipeline, step_id))
        return rows[0] if rows else None

    def set_materialization(self, pipeline: str, step_id: str, fingerprint: str, path: Optional[str], rows: Optional[int]) -> None:
        self.execute("INSERT OR REPLACE INTO materializations VALUES (?,?,?,?,?,?)",
                     (pipeline, step_id, fingerprint, path, rows, now_iso()))

    def clear_materializations(self, pipeline: str) -> None:
        self.execute("DELETE FROM materializations WHERE pipeline=?", (pipeline,))

    # ---- watermarks ------------------------------------------------------
    def get_watermark(self, pipeline: str, key: str) -> Optional[str]:
        rows = self.query("SELECT value FROM watermarks WHERE pipeline=? AND key=?", (pipeline, key))
        return rows[0]["value"] if rows else None

    def set_watermark(self, pipeline: str, key: str, value: Any) -> None:
        self.execute("INSERT OR REPLACE INTO watermarks VALUES (?,?,?,?)", (pipeline, key, str(value), now_iso()))

    # ---- models ----------------------------------------------------------
    def register_model(self, name: str, path: str, task: str, metrics: dict) -> int:
        with self._lock:
            row = self._con.execute("SELECT COALESCE(MAX(version),0)+1 AS v FROM models WHERE name=?", (name,)).fetchone()
            version = int(row["v"])
            self._con.execute("INSERT INTO models VALUES (?,?,?,?,?,?)",
                              (name, version, path, task, json.dumps(metrics, default=str), now_iso()))
            self._con.commit()
        return version

    def next_model_version(self, name: str) -> int:
        return int(self.query("SELECT COALESCE(MAX(version),0)+1 AS v FROM models WHERE name=?", (name,))[0]["v"])

    def get_model(self, name: str, version: Optional[int] = None) -> Optional[dict]:
        if version:
            rows = self.query("SELECT * FROM models WHERE name=? AND version=?", (name, int(version)))
        else:
            rows = self.query("SELECT * FROM models WHERE name=? ORDER BY version DESC LIMIT 1", (name,))
        if not rows:
            return None
        rows[0]["metrics"] = json.loads(rows[0]["metrics"] or "{}")
        return rows[0]

    def models(self) -> list[dict]:
        rows = self.query("SELECT * FROM models ORDER BY name, version DESC")
        for r in rows:
            r["metrics"] = json.loads(r["metrics"] or "{}")
        return rows

    # ---- streaming -------------------------------------------------------
    def save_stream_batch(self, job: str, rec: dict) -> None:
        self.execute("INSERT INTO stream_batches VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                     (job, rec["batch_id"], now_iso(), rec["rows_in"], rec["rows_ok"], rec["rows_dead"],
                      rec["rows_late"], rec["windows_emitted"], rec["lag"], rec["duration"], rec.get("watermark")))

    def stream_batches(self, job: Optional[str] = None, limit: int = 200) -> list[dict]:
        if job:
            return self.query("SELECT * FROM stream_batches WHERE job=? ORDER BY ts DESC LIMIT ?", (job, limit))
        return self.query("SELECT * FROM stream_batches ORDER BY ts DESC LIMIT ?", (limit,))
