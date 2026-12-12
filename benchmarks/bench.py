"""Scalability benchmark (the 'testing' part of the project).

Measures, for growing data volumes:
  * batch pipeline wall time on DuckDB with 1..N threads (vertical scaling / speed-up)
  * cached re-run time (incremental execution)
  * optional: the same pipeline on Spark (--spark, needs pyspark + Java 17/21 or the Docker image)
  * streaming throughput for several micro-batch sizes

    python benchmarks/bench.py --rows 100000 1000000 5000000 --threads 1 2 4 8
Results are written to benchmarks/RESULTS.md
"""
from __future__ import annotations

import argparse
import os
import platform
import shutil
import tempfile
import textwrap
import time
from pathlib import Path

from pipeforge import Runner, load_config
from pipeforge.datagen import customers, orders, products
from pipeforge.streaming.broker import FileBroker
from pipeforge.streaming.job import StreamJob, load_stream_config
from pipeforge.streaming.producer import produce_events

PIPELINE = """
name: bench
engine: {engine}
engine_options: {options}
max_workers: 4
steps:
  - {{id: raw_orders, type: source.parquet, path: data/orders.parquet, materialize: false}}
  - {{id: raw_customers, type: source.parquet, path: data/customers.parquet, materialize: false}}
  - {{id: raw_products, type: source.parquet, path: data/products.parquet, materialize: false}}
  - id: orders
    type: transform.clean
    input: raw_orders
    layer: silver
    lower: [status]
    cast: {{customer_id: BIGINT, order_ts: TIMESTAMP}}
    dedupe: [order_id]
    checks:
      - {{type: not_null, column: customer_id, severity: quarantine}}
      - {{type: range, column: quantity, min: 1, severity: quarantine}}
  - {{id: customers, type: transform.clean, input: raw_customers, upper: [country], dedupe: [customer_id]}}
  - id: order_items
    type: transform.sql
    layer: gold
    sql: |
      SELECT o.order_id, CAST(o.order_ts AS DATE) AS order_date, o.customer_id, c.country, p.category,
             o.quantity * o.unit_price AS revenue, o.status
      FROM orders o JOIN customers c ON c.customer_id = o.customer_id JOIN raw_products p ON p.product_id = o.product_id
  - id: daily
    type: transform.sql
    layer: gold
    sql: SELECT order_date, country, category, COUNT(*) AS n, SUM(revenue) AS revenue, COUNT(DISTINCT customer_id) AS customers FROM order_items GROUP BY 1, 2, 3
  - id: top_customers
    type: transform.sql
    layer: gold
    sql: |
      SELECT * FROM (SELECT customer_id, country, SUM(revenue) AS revenue,
             ROW_NUMBER() OVER (PARTITION BY country ORDER BY SUM(revenue) DESC) AS rk
      FROM order_items GROUP BY 1, 2) t WHERE rk <= 10
"""

STREAM = """
name: bench_stream
kind: stream
broker: {{type: file, path: broker}}
source: {{topic: clicks, max_batch: {batch}, poll_interval: 0.05}}
event_time: ts
watermark: 10s
checks: [{{type: not_null, column: user_id}}]
raw_sink: {{path: lake/bronze/bench_stream/events}}
windows:
  - {{name: views, size: 1m, group_by: [page], metrics: {{views: "COUNT(*)", users: "COUNT(DISTINCT user_id)"}}}}
"""


def make_data(root: Path, rows: int) -> None:
    d = root / "data"
    d.mkdir(parents=True, exist_ok=True)
    n_cust = max(1000, rows // 25)
    orders(rows, n_customers=n_cust).to_parquet(d / "orders.parquet", index=False)
    customers(n_cust).rename(columns=lambda c: c.lower().replace(" ", "_")).to_parquet(d / "customers.parquet", index=False)
    products().to_parquet(d / "products.parquet", index=False)


def run_batch(root: Path, engine: str, options: dict, full: bool = True) -> tuple[float, bool]:
    f = root / "pipeline.yml"
    f.write_text(textwrap.dedent(PIPELINE.format(engine=engine, options=options)))
    r = Runner(load_config(f))
    t = time.perf_counter()
    res = r.run(full_refresh=full)
    dt = time.perf_counter() - t
    r.close()
    return dt, res.ok


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, nargs="+", default=[100_000, 1_000_000])
    ap.add_argument("--threads", type=int, nargs="+", default=[1, 2, 4, 8])
    ap.add_argument("--spark", action="store_true")
    ap.add_argument("--events", type=int, default=100_000)
    ap.add_argument("--out", default=str(Path(__file__).parent / "RESULTS.md"))
    a = ap.parse_args()
    import logging
    logging.getLogger("pipeforge").setLevel(logging.ERROR)

    lines = ["# Benchmark results", "",
             f"Machine: {platform.machine()}, {os.cpu_count()} logical cores, Python {platform.python_version()}, {platform.system()}.",
             "Pipeline: 3 parquet sources -> clean/dedupe/quarantine -> 3-way join -> 2 gold aggregates (incl. window function), all written to the lake.",
             "", "## Batch: DuckDB engine, thread scaling", "",
             "| rows | " + " | ".join(f"{t} thr (s)" for t in a.threads) + " | speed-up | rows/s (best) | cached re-run (s) |",
             "|---|" + "---|" * (len(a.threads) + 3)]
    spark_lines = []
    for rows in a.rows:
        root = Path(tempfile.mkdtemp(prefix="pf_bench_"))
        try:
            make_data(root, rows)
            times = []
            for th in a.threads:
                dt, ok = run_batch(root, "duckdb", {"threads": th})
                assert ok
                times.append(dt)
                print(f"rows={rows:>9,} duckdb threads={th}: {dt:.2f}s")
            cached, _ = run_batch(root, "duckdb", {"threads": a.threads[-1]}, full=False)
            lines.append(f"| {rows:,} | " + " | ".join(f"{t:.2f}" for t in times) +
                         f" | {times[0] / min(times):.2f}x | {rows / min(times):,.0f} | {cached:.3f} |")
            if a.spark:
                dt, ok = run_batch(root, "spark", {"master": os.environ.get("SPARK_MASTER", "local[*]")})
                print(f"rows={rows:>9,} spark: {dt:.2f}s ok={ok}")
                spark_lines.append(f"| {rows:,} | {dt:.2f} | {rows / dt:,.0f} | {min(times):.2f} |")
        finally:
            shutil.rmtree(root, ignore_errors=True)
    if spark_lines:
        lines += ["", f"## Batch: Spark engine ({os.environ.get('SPARK_MASTER', 'local[*]')})", "",
                  "Includes JVM / session start-up. | rows | Spark (s) | rows/s | DuckDB best (s) |".replace(". |", ".\n\n|"),
                  "|---|---|---|---|"] + spark_lines

    lines += ["", "## Streaming: micro-batch size vs throughput", "",
              f"{a.events:,} click events, file broker, 1-minute windows, checks + raw sink + exactly-once state.", "",
              "| max_batch | batches | total (s) | events/s | avg batch latency (ms) |", "|---|---|---|---|---|"]
    for batch in (500, 2000, 10000, 50000):
        root = Path(tempfile.mkdtemp(prefix="pf_bench_s_"))
        try:
            produce_events(FileBroker(root / "broker"), "clicks", total=a.events, rate=0, virtual_rate=200)
            (root / "stream.yml").write_text(textwrap.dedent(STREAM.format(batch=batch)))
            job = StreamJob(load_stream_config(str(root / "stream.yml")))
            t = time.perf_counter()
            tot = job.run(idle_exit=True, drain=True)
            dt = time.perf_counter() - t
            job.close()
            print(f"stream max_batch={batch}: {dt:.2f}s {a.events / dt:,.0f} ev/s")
            lines.append(f"| {batch:,} | {tot['batches']} | {dt:.2f} | {a.events / dt:,.0f} | {1000 * dt / tot['batches']:.0f} |")
        finally:
            shutil.rmtree(root, ignore_errors=True)
    Path(a.out).write_text("\n".join(lines) + "\n")
    print(f"\nwritten to {a.out}")


if __name__ == "__main__":
    main()
