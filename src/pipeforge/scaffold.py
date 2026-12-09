"""`pf init`: create a ready-to-run project."""
from __future__ import annotations

from pathlib import Path

from .errors import ConfigError

PLUGIN = '''"""Your own step types and checks live here - every *.py in plugins/ is loaded automatically."""
from pipeforge import check, step


@step("transform.top_n")
def top_n(ctx):
    """Keep the N largest rows by a column. Params: by, n."""
    ctx.engine.sql(ctx.out, f"SELECT * FROM {ctx.input()} ORDER BY {ctx.param('by')} DESC LIMIT {int(ctx.param('n', 10))}")


@check("positive")
def positive(engine, table, c):
    """Column must be > 0 (row-level check: return a predicate that is TRUE for bad rows)."""
    return {"predicate": f"{c['column']} <= 0"}
'''

BATCH = '''name: {name}
description: Starter batch pipeline - replace the generated sources with your own files / APIs / databases
engine: duckdb
vars:
  rows: 20000

steps:
  - id: raw_orders
    type: source.generate          # swap for: source.csv / source.json / source.parquet / source.http / source.database
    dataset: ecommerce.orders
    rows: ${{rows}}
    layer: bronze

  - id: raw_products
    type: source.generate
    dataset: ecommerce.products
    layer: bronze

  - id: orders
    type: transform.clean
    input: raw_orders
    layer: silver
    lower: [status]
    cast: {{order_ts: TIMESTAMP, customer_id: BIGINT}}
    dedupe: [order_id]
    checks:
      - {{type: unique, column: order_id}}
      - {{type: not_null, column: customer_id, severity: quarantine}}
      - {{type: positive, column: quantity, severity: quarantine}}     # custom check from plugins/custom.py

  - id: revenue_by_category
    type: transform.sql
    layer: gold
    sql: |
      SELECT p.category, COUNT(*) AS orders, ROUND(SUM(o.quantity * o.unit_price), 2) AS revenue
      FROM orders o JOIN raw_products p USING (product_id)
      GROUP BY p.category

  - id: top_categories
    type: transform.top_n          # custom step from plugins/custom.py
    input: revenue_by_category
    layer: gold
    by: revenue
    n: 3

  - id: print_top
    type: sink.console
    input: top_categories
'''

ML = BATCH + '''
  - id: order_features
    type: transform.sql
    sql: |
      SELECT o.quantity, o.unit_price, o.payment_method, p.category,
             CASE WHEN o.status = 'returned' THEN 1 ELSE 0 END AS is_returned
      FROM orders o JOIN raw_products p USING (product_id)

  - id: return_model
    type: ml.train
    input: order_features
    layer: gold
    name: return_risk
    target: is_returned
    model: gradient_boosting
'''

STREAM = '''# pf produce --topic clicks --total 10000 && pf stream stream.yml --idle-exit --drain
name: {name}
kind: stream
broker: {{type: file, path: .pipeforge/broker}}     # real Kafka: {{type: kafka, bootstrap: "localhost:19092"}}
source: {{topic: clicks, max_batch: 2000, poll_interval: 1s}}
event_time: ts
watermark: 10s
checks:
  - {{type: not_null, column: user_id}}
raw_sink: {{path: lake/bronze/{name}/events, partition_by: [event_date]}}
windows:
  - name: views_1m
    size: 1m
    group_by: [page]
    metrics: {{views: COUNT(*), users: COUNT(DISTINCT user_id)}}
'''

README = '''# {name}

Created with PipeForge.

    pf run                 # run pipeline.yml
    pf plan                # what would run / what is cached
    pf status              # last runs, steps, quality checks
    pf tables              # tables in the lake
    pf query "select * from gold.top_categories"
    pf dashboard           # UI
    pf steps               # all available step types

Add your own step types in `plugins/`.
'''


def scaffold(name: str, template: str = "batch") -> Path:
    root = Path(name)
    if root.exists() and any(root.iterdir()):
        raise ConfigError(f"Directory '{name}' already exists and is not empty")
    if template not in ("batch", "stream", "ml"):
        raise ConfigError("template must be batch | stream | ml")
    ident = "".join(ch if ch.isalnum() else "_" for ch in root.name)
    (root / "plugins").mkdir(parents=True, exist_ok=True)
    (root / "plugins" / "custom.py").write_text(PLUGIN)
    (root / "README.md").write_text(README.format(name=ident))
    (root / ".gitignore").write_text(".pipeforge/\nlake/\nmodels/\n")
    (root / "pipeline.yml").write_text((ML if template == "ml" else BATCH).format(name=ident))
    if template == "stream":
        (root / "stream.yml").write_text(STREAM.format(name=f"{ident}_stream"))
    return root
