"""`pf` command line."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Optional

import typer
from rich.table import Table

from .errors import PipeForgeError
from .log import console

app = typer.Typer(help="PipeForge - plug-and-play end-to-end data pipelines.", no_args_is_help=True,
                  pretty_exceptions_show_locals=False, add_completion=False)

VarOpt = typer.Option(None, "--var", "-v", help="Override a pipeline variable: -v key=value (repeatable)")


def _vars(pairs: Optional[list[str]]) -> dict:
    out = {}
    for p in pairs or []:
        if "=" not in p:
            raise typer.BadParameter(f"--var expects key=value, got '{p}'")
        k, v = p.split("=", 1)
        try:
            out[k] = json.loads(v)
        except json.JSONDecodeError:
            out[k] = v
    return out


def _fail(e: Exception) -> None:
    console.print(f"[bold red]Error:[/] {e}")
    raise typer.Exit(1)


def _rich_table(rows: list[dict], cols: Optional[list[str]] = None, title: str = "") -> Table:
    cols = cols or (list(rows[0]) if rows else [])
    t = Table(title=title or None, header_style="bold")
    for c in cols:
        t.add_column(c)
    colors = {"success": "green", "failed": "red", "cached": "blue", "skipped": "yellow", "running": "yellow"}
    for r in rows:
        cells = []
        for c in cols:
            v = "" if r.get(c) is None else str(r.get(c))
            cells.append(f"[{colors[v]}]{v}[/]" if v in colors else v.replace("[", r"\["))
        t.add_row(*cells)
    return t


def _load(file: str, var: Optional[list[str]], engine: Optional[str] = None):
    from .config import load_config
    cfg = load_config(file, _vars(var))
    if engine:
        cfg.engine = engine
    return cfg


def _store(project: Optional[str]):
    from .catalog import find_project
    from .state import StateStore
    root = Path(project).resolve() if project else find_project()
    return root, StateStore(root / ".pipeforge")


# ---------------------------------------------------------------- pipelines
@app.command()
def run(file: str = typer.Argument("pipeline.yml"), select: Optional[str] = typer.Option(None, "--select", "-s", help="Comma separated step ids; runs them plus everything upstream"),
        resume: bool = typer.Option(False, help="Continue the last failed run (finished steps are not redone)"),
        full_refresh: bool = typer.Option(False, "--full-refresh", help="Ignore the cache, recompute everything"),
        engine: Optional[str] = typer.Option(None, help="Override engine: duckdb | spark"), var: Optional[list[str]] = VarOpt):
    """Run a pipeline."""
    try:
        from .runner import Runner
        runner = Runner(_load(file, var, engine))
        res = runner.run(select=select.split(",") if select else None, resume=resume, full_refresh=full_refresh)
        console.print(_rich_table(res.steps, ["step_id", "type", "layer", "status", "rows", "duration", "error"],
                                  f"{res.pipeline} / {res.run_id}"))
        runner.close()
        if not res.ok:
            console.print("[red]Run failed.[/] Fix the problem and run again - finished steps are restored from the cache "
                          "(add --resume to also keep non-deterministic sources).")
            raise typer.Exit(2)
    except PipeForgeError as e:
        _fail(e)


@app.command()
def validate(file: str = typer.Argument("pipeline.yml"), var: Optional[list[str]] = VarOpt):
    """Check a pipeline definition without running it."""
    try:
        from .runner import Runner
        cfg = _load(file, var)
        r = Runner(cfg)
        console.print(f"[green]OK[/] pipeline '{cfg.name}': {len(r.deps)} steps, engine={cfg.engine}")
        r.close()
    except PipeForgeError as e:
        _fail(e)


@app.command()
def plan(file: str = typer.Argument("pipeline.yml"), var: Optional[list[str]] = VarOpt):
    """Show what `run` would execute and what it would take from the cache."""
    try:
        from .runner import Runner
        r = Runner(_load(file, var))
        rows = [{"level": p["level"], "step_id": sid, "type": r.cfg.step(sid).type, "depends_on": ", ".join(r.deps[sid]),
                 "action": "cached" if p["hit"] else "run"} for sid, p in r.plan().items()]
        console.print(_rich_table(rows, title=f"plan: {r.cfg.name}"))
        r.close()
    except PipeForgeError as e:
        _fail(e)


@app.command()
def graph(file: str = typer.Argument("pipeline.yml"), var: Optional[list[str]] = VarOpt):
    """Print the lineage graph as Mermaid (paste into GitHub / mermaid.live)."""
    try:
        from .dag import to_mermaid
        from .registry import load_plugins
        cfg = _load(file, var)
        load_plugins(cfg.plugins, cfg.base_dir)
        print(to_mermaid(cfg))
    except PipeForgeError as e:
        _fail(e)


@app.command()
def report(file: str = typer.Argument("pipeline.yml"), out: str = typer.Option("report.html", "-o"), var: Optional[list[str]] = VarOpt):
    """Write a static HTML report (lineage, last run, quality results)."""
    try:
        from .report import build_report
        from .state import StateStore
        cfg = _load(file, var)
        Path(out).write_text(build_report(cfg, StateStore(cfg.state_path)))
        console.print(f"Report written to [bold]{out}[/]")
    except PipeForgeError as e:
        _fail(e)


@app.command()
def preview(file: str, step: str, n: int = typer.Option(10, "-n"), var: Optional[list[str]] = VarOpt):
    """Show the first rows of a step's output (from the last run)."""
    try:
        from .runner import Runner
        r = Runner(_load(file, var))
        df = r.engine.to_pandas(r.table(step), limit=n)
        console.print(_rich_table(json.loads(df.to_json(orient="records", date_format="iso")), list(df.columns), step))
        r.close()
    except PipeForgeError as e:
        _fail(e)


@app.command()
def clean(file: str = typer.Argument("pipeline.yml"), var: Optional[list[str]] = VarOpt):
    """Forget the cache of a pipeline (next run recomputes everything). Lake files are kept."""
    from .state import StateStore
    cfg = _load(file, var)
    StateStore(cfg.state_path).clear_materializations(cfg.name)
    console.print(f"Cache index cleared for '{cfg.name}'.")


# ---------------------------------------------------------------- discovery
@app.command()
def steps(kind: Optional[str] = typer.Argument(None, help="source | transform | sink | ml | check")):
    """List every available step type and quality check (including your plugins in ./plugins)."""
    from .registry import CHECKS, STEPS, load_plugins
    load_plugins([], Path.cwd())
    rows = [{"name": n, "description": s.doc.split("\n")[0]} for n, s in sorted(STEPS.items()) if not kind or s.kind == kind]
    if not kind or kind == "check":
        rows += [{"name": f"check: {n}", "description": c.doc.split("\n")[0]} for n, c in sorted(CHECKS.items())]
    console.print(_rich_table(rows))


@app.command()
def profile(path: str, fmt: Optional[str] = typer.Option(None, "--format")):
    """Profile a data file or directory: types, nulls, distinct, min/max."""
    try:
        from .engines.duckdb_engine import DuckDBEngine
        from .quality.profiler import profile as prof
        from .steps.sources import detect_format
        e = DuckDBEngine()
        e.read_files("t", fmt or detect_format(path), path, view=True)
        console.print(_rich_table(prof(e, "t"), ["column", "type", "nulls", "null_pct", "distinct", "unique", "min", "max", "mean"],
                                  f"{path} ({e.count('t')} rows)"))
    except PipeForgeError as e:
        _fail(e)


@app.command()
def auto(data: str, out: str = typer.Option("pipeline.yml", "-o"), name: Optional[str] = typer.Option(None),
         run_it: bool = typer.Option(False, "--run", help="Run the generated pipeline right away")):
    """Hackathon mode: point at a folder of csv/json/parquet files, get a full bronze-silver-gold pipeline."""
    try:
        from .autopipe import generate_pipeline
        text = generate_pipeline(data, out, name)
        Path(out).parent.mkdir(parents=True, exist_ok=True)
        Path(out).write_text(text)
        console.print(f"Generated [bold]{out}[/]. Review it, then: pf run {out}")
        if run_it:
            run(out, None, False, False, None, None)
    except PipeForgeError as e:
        _fail(e)


@app.command()
def init(name: str, template: str = typer.Option("batch", help="batch | stream | ml")):
    """Scaffold a new project folder with a working example pipeline and a plugin stub."""
    try:
        from .scaffold import scaffold
        path = scaffold(name, template)
        console.print(f"Project created in [bold]{path}[/]\n  cd {name} && pf run")
    except PipeForgeError as e:
        _fail(e)


@app.command("gen-data")
def gen_data(out: str = typer.Option("data", "-o"), rows: int = typer.Option(50_000), seed: int = 42):
    """Generate the (dirty) e-commerce demo dataset: orders.csv, customers.json, products.parquet."""
    from .datagen import write_ecommerce
    for k, v in write_ecommerce(out, rows, seed).items():
        console.print(f"  {k:<10} -> {v}")


# ---------------------------------------------------------------- state
@app.command()
def status(project: Optional[str] = typer.Option(None, help="Project directory (default: auto-detect)"), n: int = typer.Option(10, "-n")):
    """Recent runs and the steps of the latest one."""
    root, store = _store(project)
    runs = store.runs(limit=n)
    console.print(_rich_table(runs, ["run_id", "pipeline", "status", "engine", "trigger", "started_at", "duration", "error"], f"runs in {root}"))
    if runs:
        console.print(_rich_table(store.step_runs(runs[0]["run_id"]), ["step_id", "type", "status", "rows", "duration", "error"],
                                  f"steps of {runs[0]['run_id']}"))
        checks = store.checks(runs[0]["run_id"])
        if checks:
            console.print(_rich_table(checks, ["step_id", "check_name", "severity", "passed", "detail"], "quality checks"))


@app.command()
def tables(project: Optional[str] = typer.Option(None)):
    """List the tables in the lake."""
    from .catalog import list_tables
    root, _ = _store(project)
    rows = [{"table": t["qualified"], "pipeline": t["pipeline"], "files": t["files"], "size_kb": round(t["bytes"] / 1024, 1)}
            for t in list_tables(root / "lake")]
    console.print(_rich_table(rows, title=f"lake: {root / 'lake'}"))


@app.command()
def query(sql: str, project: Optional[str] = typer.Option(None), n: int = typer.Option(50, "-n")):
    """Run SQL over the lake, e.g. pf query "select * from gold.daily_revenue"."""
    try:
        from .catalog import open_lake
        root, _ = _store(project)
        engine, _ = open_lake(root / "lake")
        df = engine.to_pandas(f"SELECT * FROM ({sql.rstrip(';')}) q", limit=n)
        console.print(_rich_table(json.loads(df.to_json(orient="records", date_format="iso")), list(df.columns)))
    except Exception as e:  # noqa: BLE001
        _fail(e)


# ---------------------------------------------------------------- streaming
@app.command()
def stream(file: str = typer.Argument("stream.yml"), max_batches: Optional[int] = typer.Option(None),
           duration: Optional[float] = typer.Option(None, help="Stop after N seconds"),
           idle_exit: bool = typer.Option(False, "--idle-exit", help="Stop when the topic is exhausted"),
           drain: bool = typer.Option(False, help="Finalise open windows on exit"), var: Optional[list[str]] = VarOpt):
    """Run a streaming job (kind: stream)."""
    try:
        from .streaming.job import StreamJob, load_stream_config
        job = StreamJob(load_stream_config(file, _vars(var)))
        totals = job.run(max_batches=max_batches, duration=duration, idle_exit=idle_exit, drain=drain)
        job.close()
        console.print(_rich_table([totals], title="stream totals"))
    except PipeForgeError as e:
        _fail(e)


@app.command()
def produce(topic: str = typer.Option("clicks"), total: int = typer.Option(5000), rate: float = typer.Option(0, help="events/s; 0 = as fast as possible with virtual event time"),
            kafka: Optional[str] = typer.Option(None, help="Kafka bootstrap servers; default = local file broker"),
            broker_path: str = typer.Option(".pipeforge/broker"), seed: int = 42, clean_data: bool = typer.Option(False, "--clean")):
    """Produce synthetic clickstream events to a topic."""
    try:
        from .streaming.broker import create_broker
        from .streaming.producer import produce_events
        b = create_broker({"type": "kafka", "bootstrap": kafka} if kafka else {"type": "file", "path": broker_path}, Path.cwd())
        n = produce_events(b, topic, total, rate, seed, dirty=not clean_data)
        b.close()
        console.print(f"Produced {n} events to '{topic}'")
    except PipeForgeError as e:
        _fail(e)


# ---------------------------------------------------------------- orchestration
@app.command()
def schedule(file: str = typer.Argument("pipeline.yml"), cron: Optional[str] = typer.Option(None, help='e.g. "*/5 * * * *"'),
             every: Optional[str] = typer.Option(None, help="e.g. 30s, 10m"), max_runs: Optional[int] = typer.Option(None), var: Optional[list[str]] = VarOpt):
    """Run a pipeline repeatedly (cron or interval). Ctrl+C to stop."""
    try:
        from .orchestration.scheduler import schedule as sched
        sched(file, cron, every, max_runs, _vars(var))
    except (PipeForgeError, ValueError) as e:
        _fail(e)


@app.command("export-airflow")
def export_airflow_cmd(file: str = typer.Argument("pipeline.yml"), out: Optional[str] = typer.Option(None, "-o"), var: Optional[list[str]] = VarOpt):
    """Generate an Apache Airflow DAG file for the pipeline."""
    try:
        from .orchestration.airflow import export_airflow
        from .registry import load_plugins
        cfg = _load(file, var)
        load_plugins(cfg.plugins, cfg.base_dir)
        text = export_airflow(cfg)
        if out:
            Path(out).write_text(text)
            console.print(f"Airflow DAG written to {out}")
        else:
            print(text)
    except PipeForgeError as e:
        _fail(e)


# ---------------------------------------------------------------- serving
@app.command()
def serve(project: Optional[str] = typer.Option(None), host: str = "127.0.0.1", port: int = 8000):
    """Start the REST API over the lake (tables, SQL, runs, models, /metrics)."""
    import uvicorn
    root, _ = _store(project)
    os.environ["PF_PROJECT"] = str(root)
    uvicorn.run("pipeforge.serving.api:app", host=host, port=port)


@app.command()
def dashboard(project: Optional[str] = typer.Option(None), port: int = 8501):
    """Open the Streamlit dashboard (runs, lineage, quality, data explorer, streaming, models)."""
    root, _ = _store(project)
    env = {**os.environ, "PF_PROJECT": str(root)}
    script = Path(__file__).parent / "serving" / "dashboard.py"
    subprocess.run([sys.executable, "-m", "streamlit", "run", str(script), "--server.port", str(port),
                    "--server.headless", "true", "--browser.gatherUsageStats", "false"], env=env, check=False)


if __name__ == "__main__":
    app()
