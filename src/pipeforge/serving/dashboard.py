"""Streamlit dashboard. Start with `pf dashboard`."""
from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

from pipeforge.catalog import find_project, open_lake
from pipeforge.quality.profiler import profile
from pipeforge.state import StateStore

st.set_page_config(page_title="PipeForge", page_icon=":factory:", layout="wide")
ROOT = find_project()
store = StateStore(ROOT / ".pipeforge")
STATUS_COLOR = {"success": "#27ae60", "cached": "#2980b9", "failed": "#c0392b", "skipped": "#7f8c8d", None: "#bdc3c7"}
LAYER_COLOR = {"bronze": "#cd7f32", "silver": "#9aa0a6", "gold": "#d4a017"}


@st.cache_resource(ttl=10)
def lake():
    return open_lake(ROOT / "lake")


def manifests() -> dict:
    d = ROOT / ".pipeforge" / "pipelines"
    return {f.stem: json.loads(f.read_text()) for f in sorted(d.glob("*.json"))} if d.is_dir() else {}


st.sidebar.title("PipeForge")
st.sidebar.caption(str(ROOT))
page = st.sidebar.radio("View", ["Overview", "Lineage", "Data quality", "Data explorer", "Streaming", "Models"])
if st.sidebar.button("Refresh"):
    st.cache_resource.clear()
    st.rerun()

runs = pd.DataFrame(store.runs(limit=200))

if page == "Overview":
    st.header("Pipeline runs")
    if runs.empty:
        st.info("No runs yet. Run a pipeline: `pf run pipeline.yml`")
        st.stop()
    done = runs[runs.status != "running"]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Runs", len(runs))
    c2.metric("Success rate", f"{100 * (done.status == 'success').mean():.0f}%" if len(done) else "-")
    c3.metric("Pipelines", runs.pipeline.nunique())
    c4.metric("Median duration", f"{done.duration.median():.2f}s" if len(done) else "-")
    fig = px.bar(done.sort_values("started_at"), x="started_at", y="duration", color="status", hover_data=["run_id", "pipeline"],
                 color_discrete_map=STATUS_COLOR, title="Run duration (s)")
    st.plotly_chart(fig, use_container_width=True)
    st.dataframe(runs[["run_id", "pipeline", "status", "engine", "trigger", "started_at", "duration", "error"]],
                 use_container_width=True, hide_index=True)
    rid = st.selectbox("Inspect run", runs.run_id)
    steps = pd.DataFrame(store.step_runs(rid))
    if not steps.empty:
        st.plotly_chart(px.bar(steps, x="duration", y="step_id", color="status", orientation="h", color_discrete_map=STATUS_COLOR,
                               title="Step durations (s)").update_yaxes(autorange="reversed"), use_container_width=True)
        st.dataframe(steps[["step_id", "type", "layer", "status", "rows", "duration", "attempts", "error", "metrics"]],
                     use_container_width=True, hide_index=True)

elif page == "Lineage":
    st.header("Lineage")
    ms = manifests()
    if not ms:
        st.info("Run a pipeline first.")
        st.stop()
    name = st.selectbox("Pipeline", list(ms))
    m = ms[name]
    last = store.last_run(name)
    statuses = {s["step_id"]: s["status"] for s in store.step_runs(last["run_id"])} if last else {}
    color_by = st.radio("Colour by", ["layer", "last run status"], horizontal=True)
    dot = ["digraph G {", "rankdir=LR;", 'node [style="filled,rounded", shape=box, fontname="Helvetica", fontcolor=white, color="#ffffff00"];']
    for sid, info in m["steps"].items():
        color = LAYER_COLOR.get(info["layer"], "#5d6d7e") if color_by == "layer" else STATUS_COLOR.get(statuses.get(sid), "#bdc3c7")
        shape = {"source": "cylinder", "sink": "folder", "ml": "hexagon"}.get(info["type"].split(".")[0], "box")
        dot.append(f'"{sid}" [label="{sid}\\n{info["type"]}", fillcolor="{color}", shape={shape}];')
    for sid, ups in m["deps"].items():
        dot += [f'"{u}" -> "{sid}";' for u in ups]
    st.graphviz_chart("\n".join(dot + ["}"]), use_container_width=True)
    st.caption(f"{m['description']} - engine: {m['engine']} - definition: {m['file']}")

elif page == "Data quality":
    st.header("Data quality")
    checks = pd.DataFrame(store.checks(limit=5000))
    if checks.empty:
        st.info("No quality checks recorded yet.")
        st.stop()
    checks["result"] = checks.passed.map({1: "passed", 0: "failed"})
    c1, c2, c3 = st.columns(3)
    c1.metric("Checks evaluated", len(checks))
    c2.metric("Pass rate", f"{100 * checks.passed.mean():.1f}%")
    c3.metric("Rows flagged", int(checks.failed_rows.fillna(0).sum()))
    agg = checks.groupby(["run_id", "result"]).size().reset_index(name="checks")
    st.plotly_chart(px.bar(agg, x="run_id", y="checks", color="result", title="Checks per run",
                           color_discrete_map={"passed": "#27ae60", "failed": "#c0392b"}), use_container_width=True)
    only_failed = st.checkbox("Only failed", value=False)
    view = checks[checks.passed == 0] if only_failed else checks
    st.dataframe(view[["ts", "pipeline", "step_id", "check_name", "severity", "result", "failed_rows", "total_rows", "detail"]],
                 use_container_width=True, hide_index=True)

elif page == "Data explorer":
    st.header("Data explorer")
    engine, tables = lake()
    if not tables:
        st.info("The lake is empty.")
        st.stop()
    names = [t["qualified"] for t in tables]
    default = next((i for i, n in enumerate(names) if n.startswith("gold.")), 0)
    tname = st.selectbox("Table", names, index=default)
    n = engine.count(tname)
    df = engine.to_pandas(tname, limit=5000)
    c1, c2, c3 = st.columns(3)
    c1.metric("Rows", f"{n:,}")
    c2.metric("Columns", len(df.columns))
    c3.metric("Size", f"{next(t['bytes'] for t in tables if t['qualified'] == tname) / 1024:.0f} KB")
    tab1, tab2, tab3, tab4 = st.tabs(["Preview", "Chart", "Profile", "SQL"])
    with tab1:
        st.dataframe(df.head(500), use_container_width=True, hide_index=True)
    with tab2:
        num = list(df.select_dtypes("number").columns)
        if not num:
            st.info("No numeric columns to plot.")
        else:
            a, b, c, d = st.columns(4)
            kind = a.selectbox("Chart", ["bar", "line", "scatter", "histogram", "box"])
            x = b.selectbox("X", list(df.columns))
            y = c.selectbox("Y", num)
            color = d.selectbox("Colour", [None] + [col for col in df.columns if df[col].nunique() <= 20])
            data = df.sort_values(x) if kind == "line" else df
            fig = {"bar": px.bar, "line": px.line, "scatter": px.scatter, "box": px.box}.get(kind, None)
            fig = px.histogram(data, x=y, color=color) if kind == "histogram" else fig(data, x=x, y=y, color=color)
            st.plotly_chart(fig, use_container_width=True)
    with tab3:
        st.dataframe(pd.DataFrame(profile(engine, tname)), use_container_width=True, hide_index=True)
    with tab4:
        sql = st.text_area("SQL over the lake", f"SELECT * FROM {tname} LIMIT 100")
        if st.button("Run"):
            try:
                st.dataframe(engine.to_pandas(f"SELECT * FROM ({sql.rstrip(';')}) q", limit=10000), use_container_width=True, hide_index=True)
            except Exception as e:  # noqa: BLE001
                st.error(str(e))

elif page == "Streaming":
    st.header("Streaming jobs")
    batches = pd.DataFrame(store.stream_batches(limit=2000))
    if batches.empty:
        st.info("No streaming batches yet. `pf produce` + `pf stream stream.yml`")
        st.stop()
    job = st.selectbox("Job", sorted(batches.job.unique()))
    b = batches[batches.job == job].sort_values("ts")
    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Events", f"{int(b.rows_in.sum()):,}")
    c2.metric("Dead-lettered", f"{int(b.rows_dead.sum()):,}")
    c3.metric("Late", f"{int(b.rows_late.sum()):,}")
    c4.metric("Current lag", f"{int(b.lag.iloc[-1]):,}")
    c5.metric("Throughput", f"{b.rows_in.sum() / max(b.duration.sum(), 1e-9):,.0f} ev/s")
    st.plotly_chart(px.line(b, x="ts", y=["rows_in", "rows_ok", "rows_dead", "rows_late"], title="Rows per micro-batch"), use_container_width=True)
    l, r = st.columns(2)
    l.plotly_chart(px.area(b, x="ts", y="lag", title="Consumer lag (messages)"), use_container_width=True)
    r.plotly_chart(px.line(b, x="ts", y="duration", title="Batch processing time (s)"), use_container_width=True)
    engine, tables = lake()
    wins = [t["qualified"] for t in tables if t["pipeline"] == job and t["layer"] == "gold"]
    if wins:
        w = st.selectbox("Window output", wins)
        wdf = engine.to_pandas(f"SELECT * FROM {w} ORDER BY window_start", limit=20000)
        metrics = [c for c in wdf.select_dtypes("number").columns]
        dims = [c for c in wdf.columns if c not in metrics and not c.startswith("window_")]
        if metrics:
            m = st.selectbox("Metric", metrics)
            st.plotly_chart(px.line(wdf, x="window_start", y=m, color=dims[0] if dims else None, title=f"{w}: {m}"), use_container_width=True)
        st.dataframe(wdf.tail(200), use_container_width=True, hide_index=True)

elif page == "Models":
    st.header("Model registry")
    models = store.models()
    if not models:
        st.info("No models yet. Add an `ml.train` step.")
        st.stop()
    rows = [{"name": m["name"], "version": m["version"], "task": m["task"], "created_at": m["created_at"], **m["metrics"]} for m in models]
    mdf = pd.DataFrame(rows)
    st.dataframe(mdf, use_container_width=True, hide_index=True)
    name = st.selectbox("Model", sorted(mdf.name.unique()))
    hist = mdf[mdf.name == name].sort_values("version")
    metric_cols = [c for c in hist.columns if c not in ("name", "version", "task", "created_at") and hist[c].notna().any()]
    st.plotly_chart(px.line(hist, x="version", y=metric_cols, markers=True, title=f"{name}: metrics by version"), use_container_width=True)
    meta_file = Path(models[0]["path"]).parent / f"v{int(hist.version.max())}" / "meta.json"
    latest = next(m for m in models if m["name"] == name)
    meta_file = Path(latest["path"]) / "meta.json"
    if meta_file.exists():
        st.json(json.loads(meta_file.read_text()))
