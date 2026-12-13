"""REST API over the lake and the pipeline state.  Start with `pf serve`.

Set PF_API_KEY to require the header `X-API-Key`. The /query endpoint only accepts single
SELECT statements, but it is a developer convenience - do not expose it to untrusted networks.
"""
from __future__ import annotations

import json
import os
import re
import time
from pathlib import Path
from typing import Any, Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel

from ..catalog import find_project, open_lake
from ..quality.profiler import profile
from ..state import StateStore
from ..utils import IDENT, sql_str

app = FastAPI(title="PipeForge API", version="1.0.0", description="Serve lake tables, run history, quality results and models.")
_cache: dict[str, Any] = {"t": 0.0, "engine": None, "tables": []}
_FORBIDDEN = re.compile(r"\b(copy|attach|install|load|export|import|pragma|set|call|create|insert|update|delete|drop|alter)\b|"
                        r"read_(csv|json|parquet|text|blob)|glob\s*\(|;", re.I)


def project() -> Path:
    return find_project()


def store() -> StateStore:
    return StateStore(project() / ".pipeforge")


def lake():
    if time.time() - _cache["t"] > 5 or _cache["engine"] is None:   # refresh the catalog every few seconds
        if _cache["engine"] is not None:
            _cache["engine"].close()
        _cache["engine"], _cache["tables"] = open_lake(project() / "lake")
        _cache["t"] = time.time()
    return _cache["engine"], _cache["tables"]


def auth(x_api_key: Optional[str] = Header(default=None)) -> None:
    expected = os.environ.get("PF_API_KEY")
    if expected and x_api_key != expected:
        raise HTTPException(401, "Invalid or missing X-API-Key")


def _records(df) -> list[dict]:
    return json.loads(df.to_json(orient="records", date_format="iso"))


def _table(layer: str, name: str) -> dict:
    _, tables = lake()
    for t in tables:
        if t["qualified"] == f"{layer}.{name}":
            return t
    raise HTTPException(404, f"Table {layer}.{name} not found")


@app.get("/health")
def health():
    return {"status": "ok", "project": str(project())}


@app.get("/tables", dependencies=[Depends(auth)])
def tables():
    return [{k: t[k] for k in ("qualified", "layer", "pipeline", "name", "files", "bytes")} for t in lake()[1]]


@app.get("/tables/{layer}/{name}", dependencies=[Depends(auth)])
def read_table(layer: str, name: str, request: Request, limit: int = 100, offset: int = 0, order_by: Optional[str] = None):
    """Rows of a table. Any other query parameter is an equality filter: ?country=RO&status=completed"""
    t = _table(layer, name)
    engine, _ = lake()
    cols = engine.column_names(t["qualified"])
    where = []
    for k, v in request.query_params.items():
        if k in ("limit", "offset", "order_by"):
            continue
        if k not in cols:
            raise HTTPException(400, f"Unknown column '{k}'")
        where.append(f'CAST("{k}" AS VARCHAR) = {sql_str(v)}')
    sql = f"SELECT * FROM {t['qualified']}" + (f" WHERE {' AND '.join(where)}" if where else "")
    total = engine.scalar(f"SELECT COUNT(*) FROM ({sql}) q")
    if order_by:
        col, _, direction = order_by.partition(":")
        if col not in cols or direction.lower() not in ("", "asc", "desc"):
            raise HTTPException(400, "order_by must be <column>[:asc|desc]")
        sql += f' ORDER BY "{col}" {direction or "asc"}'
    sql += f" LIMIT {max(0, min(limit, 10000))} OFFSET {max(0, offset)}"
    return {"table": t["qualified"], "total": total, "rows": _records(engine.to_pandas(sql))}


@app.get("/tables/{layer}/{name}/schema", dependencies=[Depends(auth)])
def table_schema(layer: str, name: str):
    t = _table(layer, name)
    return [{"column": c, "type": ty} for c, ty in lake()[0].columns(t["qualified"])]


@app.get("/tables/{layer}/{name}/profile", dependencies=[Depends(auth)])
def table_profile(layer: str, name: str):
    return profile(lake()[0], _table(layer, name)["qualified"])


class Query(BaseModel):
    sql: str
    limit: int = 1000


@app.post("/query", dependencies=[Depends(auth)])
def run_query(q: Query):
    """Read-only SQL over the lake views (gold.<table>, silver.<table>, ...)."""
    text = q.sql.strip().rstrip(";")
    if not re.match(r"^\s*(select|with)\b", text, re.I) or _FORBIDDEN.search(text):
        raise HTTPException(400, "Only a single read-only SELECT statement over lake tables is allowed")
    try:
        df = lake()[0].to_pandas(f"SELECT * FROM ({text}) q", limit=max(1, min(q.limit, 100_000)))
    except Exception as e:  # noqa: BLE001
        raise HTTPException(400, str(e)) from e
    return {"columns": list(df.columns), "rows": _records(df)}


@app.get("/runs", dependencies=[Depends(auth)])
def runs(pipeline: Optional[str] = None, limit: int = 20):
    return store().runs(pipeline, limit)


@app.get("/runs/{run_id}", dependencies=[Depends(auth)])
def run_detail(run_id: str):
    s = store()
    found = s.query("SELECT * FROM runs WHERE run_id = ?", (run_id,))
    if not found:
        raise HTTPException(404, "run not found")
    return {**found[0], "steps": s.step_runs(run_id), "checks": s.checks(run_id)}


@app.get("/pipelines", dependencies=[Depends(auth)])
def pipelines():
    d = project() / ".pipeforge" / "pipelines"
    return [json.loads(f.read_text()) for f in sorted(d.glob("*.json"))] if d.is_dir() else []


@app.get("/models", dependencies=[Depends(auth)])
def models():
    return store().models()


class PredictBody(BaseModel):
    rows: list[dict[str, Any]]
    version: Optional[int] = None


@app.post("/predict/{model}", dependencies=[Depends(auth)])
def predict(model: str, body: PredictBody):
    """Online inference with a model trained by an `ml.train` step."""
    import pandas as pd
    from ..errors import StepError
    from ..steps.ml import load_model
    if not IDENT.match(model):
        raise HTTPException(400, "bad model name")
    try:
        est, meta = load_model(store(), model, body.version)
    except StepError as e:
        raise HTTPException(404, str(e)) from e
    df = pd.DataFrame(body.rows)
    missing = [c for c in meta["features"] if c not in df.columns]
    if missing:
        raise HTTPException(400, f"Missing features: {missing}")
    X = df[meta["features"]]
    out = {"model": model, "version": meta["version"], "predictions": est.predict(X).tolist()}
    if meta["task"] == "classification" and hasattr(est, "predict_proba") and len(est.classes_) == 2:
        out["probabilities"] = est.predict_proba(X)[:, 1].round(5).tolist()
    return out


@app.get("/stream", dependencies=[Depends(auth)])
def stream_batches(job: Optional[str] = None, limit: int = 100):
    return store().stream_batches(job, limit)


@app.get("/metrics", response_class=PlainTextResponse)
def metrics():
    """Prometheus exposition format."""
    s = store()
    out = ["# TYPE pipeforge_run_duration_seconds gauge", "# TYPE pipeforge_run_success gauge",
           "# TYPE pipeforge_step_rows gauge", "# TYPE pipeforge_check_failed_rows gauge",
           "# TYPE pipeforge_runs_total counter", "# TYPE pipeforge_stream_lag gauge",
           "# TYPE pipeforge_stream_rows_total counter"]
    for r in s.query("SELECT pipeline, status, COUNT(*) n FROM runs GROUP BY pipeline, status"):
        out.append(f'pipeforge_runs_total{{pipeline="{r["pipeline"]}",status="{r["status"]}"}} {r["n"]}')
    for name in [r["pipeline"] for r in s.query("SELECT DISTINCT pipeline FROM runs")]:
        last = s.last_run(name)
        if last["status"] == "running":
            continue
        out.append(f'pipeforge_run_duration_seconds{{pipeline="{name}"}} {last["duration"] or 0}')
        out.append(f'pipeforge_run_success{{pipeline="{name}"}} {1 if last["status"] == "success" else 0}')
        for st in s.step_runs(last["run_id"]):
            if st["rows"] is not None:
                out.append(f'pipeforge_step_rows{{pipeline="{name}",step="{st["step_id"]}"}} {st["rows"]}')
        for c in s.checks(last["run_id"]):
            out.append(f'pipeforge_check_failed_rows{{pipeline="{name}",step="{c["step_id"]}",check="{c["check_name"]}"}} {c["failed_rows"] or 0}')
    for r in s.query("SELECT job, SUM(rows_in) rows_in, SUM(rows_dead) dead, SUM(rows_late) late FROM stream_batches GROUP BY job"):
        lag = s.query("SELECT lag FROM stream_batches WHERE job = ? ORDER BY ts DESC LIMIT 1", (r["job"],))[0]["lag"]
        out.append(f'pipeforge_stream_lag{{job="{r["job"]}"}} {lag}')
        for kind in ("rows_in", "dead", "late"):
            out.append(f'pipeforge_stream_rows_total{{job="{r["job"]}",kind="{kind}"}} {r[kind]}')
    return "\n".join(out) + "\n"
