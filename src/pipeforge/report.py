"""Static HTML run report: DAG, step table, quality results. Open it in a browser or attach it to a submission."""
from __future__ import annotations

import html

from .config import PipelineConfig
from .dag import to_mermaid
from .state import StateStore


def _table(rows: list[dict], cols: list[str]) -> str:
    if not rows:
        return "<p><i>none</i></p>"
    head = "".join(f"<th>{html.escape(c)}</th>" for c in cols)
    body = ""
    for r in rows:
        tds = "".join(f"<td class='{html.escape(str(r.get(c)))}'>{html.escape('' if r.get(c) is None else str(r.get(c)))}</td>" for c in cols)
        body += f"<tr>{tds}</tr>"
    return f"<table><tr>{head}</tr>{body}</table>"


def build_report(cfg: PipelineConfig, store: StateStore) -> str:
    run = store.last_run(cfg.name)
    steps = store.step_runs(run["run_id"]) if run else []
    checks = store.checks(run["run_id"]) if run else []
    for c in checks:
        c["result"] = "passed" if c["passed"] else "FAILED"
    statuses = {s["step_id"]: s["status"] for s in steps}
    history = store.runs(cfg.name, 15)
    return f"""<!doctype html><html><head><meta charset="utf-8"><title>{cfg.name} - PipeForge report</title>
<script type="module">import mermaid from 'https://cdn.jsdelivr.net/npm/mermaid@10.9.1/dist/mermaid.esm.min.mjs';mermaid.initialize({{startOnLoad:true}});</script>
<style>body{{font-family:system-ui,sans-serif;margin:2rem auto;max-width:1100px;padding:0 1rem;color:#222}}
table{{border-collapse:collapse;width:100%;font-size:14px;margin-bottom:1.5rem}}td,th{{border-bottom:1px solid #ddd;padding:6px 8px;text-align:left}}
th{{background:#f4f4f4}}td.success,td.passed{{color:#1e8449;font-weight:600}}td.failed,td.FAILED{{color:#c0392b;font-weight:600}}
td.cached{{color:#2471a3}}h1{{margin-bottom:0}}.sub{{color:#666}}</style></head><body>
<h1>{html.escape(cfg.name)}</h1><p class="sub">{html.escape(cfg.description)} &middot; engine: {cfg.engine}
 &middot; last run: {run['run_id'] if run else 'never'} ({run['status'] if run else '-'})</p>
<h2>Lineage</h2><pre class="mermaid">{to_mermaid(cfg, statuses)}</pre>
<h2>Steps (last run)</h2>{_table(steps, ['step_id', 'type', 'layer', 'status', 'rows', 'duration', 'attempts', 'error'])}
<h2>Data quality (last run)</h2>{_table(checks, ['step_id', 'check_name', 'severity', 'result', 'detail'])}
<h2>Run history</h2>{_table(history, ['run_id', 'status', 'engine', 'trigger', 'started_at', 'duration', 'error'])}
</body></html>"""
