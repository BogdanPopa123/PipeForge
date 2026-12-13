"""Pipeline executor: DAG scheduling, parallelism, retries, caching, checkpoint/resume."""
from __future__ import annotations

import os
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from .config import PipelineConfig
from .context import StepContext
from .dag import ancestors, build_dag, topo_levels
from .engines import create_engine
from .engines.base import Engine
from .errors import PipeForgeError
from .log import get_logger
from .quality.checks import run_checks
from .registry import get_step, load_plugins
from .state import StateStore
from .utils import is_remote, now_iso, sha


@dataclass
class RunResult:
    run_id: str
    pipeline: str
    status: str
    duration: float
    steps: list[dict] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status == "success"

    def step(self, step_id: str) -> dict:
        return next(s for s in self.steps if s["step_id"] == step_id)


class Runner:
    """Run a pipeline.

    Every producing step is persisted to the lake together with a *fingerprint*
    (hash of its config, the engine and its upstream fingerprints). On the next run a
    step whose fingerprint did not change is restored from the lake instead of being
    recomputed - this gives both crash recovery (`pf run` after a failure continues
    where it stopped) and cheap incremental re-runs.
    """

    def __init__(self, cfg: PipelineConfig, engine: Optional[Engine] = None, store: Optional[StateStore] = None):
        self.cfg = cfg
        self.log = get_logger("pipeforge.run")
        load_plugins(cfg.plugins, cfg.base_dir)
        self.deps = build_dag(cfg)
        self.specs = {s.id: get_step(s.type) for s in cfg.steps if s.enabled}
        self.store = store or StateStore(cfg.state_path)
        self._engine = engine

    @property
    def engine(self) -> Engine:
        if self._engine is None:
            self._engine = create_engine(self.cfg.engine, self.cfg.engine_options)
        return self._engine

    # ---- public ----------------------------------------------------------
    def plan(self, select: Optional[list[str]] = None, full_refresh: bool = False, salt: str = "plan") -> dict:
        """Return {step_id: {'fingerprint', 'hit', 'level'}} without executing anything."""
        wanted = ancestors(self.deps, select) if select else set(self.deps)
        levels = [[s for s in lvl if s in wanted] for lvl in topo_levels(self.deps)]
        fps: dict[str, str] = {}
        plan: dict[str, dict] = {}
        for li, lvl in enumerate(levels):
            for sid in lvl:
                step, spec = self.cfg.step(sid), self.specs[sid]
                cacheable = spec.cacheable and step.cache and not step.params.get("incremental")
                payload = {"type": step.type, "params": step.params, "checks": step.checks, "layer": step.layer,
                           "engine": self.cfg.engine, "up": [fps[u] for u in self.deps[sid]]}
                if spec.signature:
                    payload["sig"] = spec.signature(step, self.cfg)
                if not cacheable:
                    payload["salt"] = salt
                fps[sid] = sha(payload)
                mat = self.store.get_materialization(self.cfg.name, sid)
                hit = bool(mat and mat["fingerprint"] == fps[sid] and not full_refresh)
                if hit and spec.produces:
                    hit = bool(mat["path"]) and (is_remote(mat["path"]) or os.path.exists(mat["path"]))
                plan[sid] = {"fingerprint": fps[sid], "hit": hit, "level": li, "mat": mat}
        return plan

    def run(self, select: Optional[list[str]] = None, resume: bool = False, full_refresh: bool = False,
            trigger: str = "manual") -> RunResult:
        cfg = self.cfg
        run_id = datetime.now().strftime("%Y%m%d-%H%M%S-") + uuid.uuid4().hex[:6]
        salt = run_id
        if resume:   # reuse the salt of the failed run so non-deterministic steps that finished are not redone
            last = self.store.last_run(cfg.name)
            if last and last["status"] == "failed":
                salt = last["trigger"].split(":", 1)[1] if last["trigger"].startswith("resume:") else last["run_id"]
                trigger = f"resume:{salt}"
                self.log.info(f"Resuming failed run {last['run_id']}")
        plan = self.plan(select, full_refresh, salt)
        # a cached step only has to be loaded if something downstream really executes
        needed = {u for sid, p in plan.items() if not p["hit"] for u in self.deps[sid]}
        _ = self.engine   # create before the worker threads start (lazy init is not thread-safe)
        self._save_manifest()
        self.store.start_run(run_id, cfg.name, cfg.engine, trigger)
        self.log.info(f"Run {run_id} | pipeline={cfg.name} engine={cfg.engine} steps={len(plan)}")
        t0 = time.time()
        records: dict[str, dict] = {}
        n_levels = max((p["level"] for p in plan.values()), default=-1) + 1
        try:
            for li in range(n_levels):
                batch = [sid for sid, p in plan.items() if p["level"] == li]
                with ThreadPoolExecutor(max_workers=max(1, min(cfg.max_workers, len(batch)))) as pool:
                    futures = {sid: pool.submit(self._run_step, sid, plan[sid], run_id, records, sid in needed)
                               for sid in batch}
                    for sid, fut in futures.items():
                        records[sid] = fut.result()
                        self.store.save_step(run_id, records[sid])
        except KeyboardInterrupt:
            self.store.end_run(run_id, "failed", time.time() - t0, "interrupted")
            raise
        failed = [r for r in records.values() if r["status"] == "failed"]
        status = "failed" if failed else "success"
        duration = time.time() - t0
        error = "; ".join(f"{r['step_id']}: {r['error']}" for r in failed) or None
        self.store.end_run(run_id, status, duration, error)
        result = RunResult(run_id, cfg.name, status, duration, list(records.values()))
        self._hook(cfg.on_failure if failed else cfg.on_success, result, error)
        (self.log.error if failed else self.log.info)(f"Run {run_id} finished: {status} in {duration:.2f}s")
        return result

    def _save_manifest(self) -> None:
        """Describe the DAG on disk so the dashboard / API can draw lineage without the YAML."""
        import json
        d = os.path.join(self.cfg.state_path, "pipelines")
        os.makedirs(d, exist_ok=True)
        manifest = {"name": self.cfg.name, "description": self.cfg.description, "engine": self.cfg.engine,
                    "file": str(self.cfg._source_file), "deps": self.deps,
                    "steps": {s.id: {"type": s.type, "layer": s.layer, "description": s.description,
                                     "checks": len(s.checks)} for s in self.cfg.steps if s.enabled}}
        with open(os.path.join(d, f"{self.cfg.name}.json"), "w") as f:
            json.dump(manifest, f, indent=2)

    def table(self, step_id: str) -> str:
        """Make sure the output of a step is loaded in the engine; returns the relation name."""
        if not self.engine.exists(step_id):
            mat = self.store.get_materialization(self.cfg.name, step_id)
            if not mat or not mat["path"]:
                raise PipeForgeError(f"Step '{step_id}' has no materialized output yet - run the pipeline first")
            self.engine.read_files(step_id, "parquet", mat["path"], view=True)
        return step_id

    def close(self) -> None:
        if self._engine is not None:
            self._engine.close()
        self.store.close()

    # ---- internals -------------------------------------------------------
    def _run_step(self, sid: str, p: dict, run_id: str, records: dict, load: bool) -> dict:
        cfg, step, spec = self.cfg, self.cfg.step(sid), self.specs[sid]
        rec = {"step_id": sid, "type": step.type, "layer": step.layer, "fingerprint": p["fingerprint"],
               "started_at": now_iso(), "attempts": 0, "rows": None, "error": None, "metrics": {}}
        t0 = time.time()
        bad_up = [u for u in self.deps[sid] if records[u]["status"] in ("failed", "skipped")]
        if bad_up:
            rec.update(status="skipped", error=f"upstream failed: {', '.join(bad_up)}")
        elif p["hit"]:
            if spec.produces and load:
                self.engine.read_files(sid, "parquet", p["mat"]["path"], view=True)
            rec.update(status="cached", rows=p["mat"]["rows"])
            self.log.info(f"  = {sid:<28} cached ({p['mat']['rows'] if p['mat']['rows'] is not None else '-'} rows)")
        else:
            ctx = StepContext(cfg=cfg, step=step, engine=self.engine, store=self.store, run_id=run_id, log=self.log)
            for attempt in range(1, step.retries + 2):
                rec["attempts"] = attempt
                try:
                    extra = spec.fn(ctx)
                    if isinstance(extra, dict):
                        ctx.metrics.update(extra)
                    path = None
                    if spec.produces:
                        run_checks(ctx, sid)
                        rec["rows"] = self.engine.count(sid)
                        if step.materialize:
                            path = cfg.lake_path(step.layer or "_staging", sid)
                            self.engine.write_files(sid, "parquet", path, mode="overwrite",
                                                    partition_by=step.params.get("partition_by") if spec.kind != "sink" else None)
                    else:
                        rec["rows"] = ctx.metrics.get("rows")
                    self.store.set_materialization(cfg.name, sid, p["fingerprint"], path, rec["rows"])
                    rec.update(status="success", error=None)
                    break
                except Exception as e:  # noqa: BLE001 - a step may fail in any way; we record and continue other branches
                    rec.update(status="failed", error=f"{type(e).__name__}: {e}")
                    if attempt <= step.retries:
                        delay = step.retry_delay * 2 ** (attempt - 1)
                        self.log.warning(f"  ! {sid} attempt {attempt} failed ({e}); retrying in {delay:.1f}s")
                        time.sleep(delay)
            rec["metrics"] = ctx.metrics
            if rec["status"] == "success":
                self.log.info(f"  + {sid:<28} {step.type:<22} {rec['rows'] if rec['rows'] is not None else '-':>10} rows  {time.time() - t0:6.2f}s")
            else:
                self.log.error(f"  x {sid:<28} FAILED: {rec['error']}")
        rec.update(ended_at=now_iso(), duration=round(time.time() - t0, 4))
        return rec

    def _hook(self, hook: Optional[dict], result: RunResult, error: Optional[str]) -> None:
        if not hook:
            return
        payload = {"pipeline": result.pipeline, "run_id": result.run_id, "status": result.status,
                   "duration": result.duration, "error": error}
        try:
            if hook.get("webhook"):
                import requests
                body = {"text": f"PipeForge: {result.pipeline} {result.status} ({result.run_id}) {error or ''}", **payload}
                requests.post(hook["webhook"], json=body, timeout=10)
            if hook.get("command"):
                env = {**os.environ, **{f"PF_{k.upper()}": str(v) for k, v in payload.items()}}
                subprocess.run(hook["command"], shell=True, env=env, cwd=self.cfg.base_dir, timeout=120, check=False)
        except Exception as e:  # noqa: BLE001
            self.log.warning(f"hook failed: {e}")
