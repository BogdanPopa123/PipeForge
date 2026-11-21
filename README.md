# PipeForge — config-driven end-to-end batch data pipelines

**Midterm milestone.** You describe a pipeline in one YAML file. PipeForge then ingests raw files in
several formats, cleans and validates them with declarative quality rules, stores every stage in a
bronze / silver / gold data lake, and builds analytics tables and exports. A run that fails can be
fixed and continued without recomputing what already worked.

It runs on a laptop with no infrastructure: the computation is done by DuckDB, an embedded,
multi-threaded analytical SQL engine.

```bash
make install     # create .venv and install
make demo        # generate dirty demo data, run the pipeline, write report.html
make report      # open the HTML report (lineage graph, steps, quality results)
make test        # 17 tests
```

---

## Contents

1. [Architecture](#architecture)
2. [Quick start](#quick-start)
3. [Midterm demo script](#midterm-demo-script)
4. [Writing a pipeline](#writing-a-pipeline)
5. [Step reference](#step-reference)
6. [Data quality](#data-quality)
7. [Caching and resume](#caching-and-resume)
8. [Command reference](#command-reference)
9. [Extending with plugins](#extending-with-plugins)
10. [How it relates to the course](#how-it-relates-to-the-course)
11. [Project layout](#project-layout)
12. [Roadmap to the final presentation](#roadmap-to-the-final-presentation)

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    C[CSV]
    J[JSON]
    P[Parquet]
  end
  subgraph PipeForge
    direction TB
    Y[pipeline.yml] --> R[Runner<br/>dependency graph · parallel steps<br/>retries · cache · resume]
    R --- E{{DuckDB engine}}
    R --> Q[Quality checks<br/>warn · fail · quarantine]
  end
  subgraph Lake[Data lake - Parquet files]
    B[(bronze<br/>raw)] --> S[(silver<br/>clean)] --> G[(gold<br/>analytics)]
    QU[(quarantine<br/>rejected rows)]
  end
  C & J & P --> R
  Q --> Lake
  G --> X[Exports<br/>CSV · Parquet]
  G --> O[pf query · report.html]
  ST[(State store - SQLite<br/>runs · steps · checks · cache)] -.-> R
```

| Idea | What it means |
|---|---|
| **Declarative** | A pipeline is a list of steps in YAML. The order is worked out from the dependencies, which are inferred from the SQL. |
| **Medallion lake** | Every step's result is saved as Parquet under `lake/<bronze\|silver\|gold>/<pipeline>/<step>/`. Bronze is raw data, silver is cleaned and validated, gold is ready for analysis. |
| **Quality gates** | Declarative checks on any step. Failing rows can be *quarantined*: moved aside so the good rows keep flowing. |
| **Cache and resume** | Each step has a fingerprint of its configuration and inputs. Steps that did not change are restored from the lake instead of recomputed. |
| **Plugins** | Every step type and check is a registered Python function; a file in `plugins/` adds new ones. |

---

## Quick start

Requirements: Python 3.10 or newer. Nothing else.

```bash
make install
source .venv/bin/activate          # puts the `pf` command on your PATH (once per terminal)
```

Run the example:

```bash
cd examples/ecommerce
pf gen-data -o data --rows 50000   # orders.csv, customers.json, products.parquet (deliberately dirty)
pf run pipeline.yml
pf status                          # runs, steps, quality-check results
pf tables                          # what is in the lake
pf query "select * from gold.daily_revenue order by order_date limit 5"
pf report pipeline.yml -o report.html
```

The generated data is messy on purpose: duplicate rows, orders without a customer, negative
quantities, invalid emails, impossible ages and inconsistent casing. The pipeline's job is to deal with all of it.

---

## Midterm demo script

About five minutes, from `examples/ecommerce` with the environment activated.

1. **The definition.** Open `pipeline.yml`: three sources in three formats, three cleaning steps
   with quality rules, five gold tables, three exports.
2. **Data and first run.**
   ```bash
   pf gen-data -o data
   pf run pipeline.yml
   ```
   Point out the warnings: 499 bad orders and 20 customers with impossible ages are quarantined,
   and the run still succeeds.
3. **Second run.** Run `pf run pipeline.yml` again: everything comes from the cache in a few milliseconds.
4. **Failure and resume.** Start clean, introduce a bug, then fix it:
   ```bash
   rm -rf lake .pipeforge
   ```
   In `customer_summary`, change `COUNT(DISTINCT category)` to `COUNT(DISTINCT categoryy)` and run
   `pf run pipeline.yml`: 12 steps succeed, `customer_summary` fails, and the step that depends on it
   is skipped. Undo the typo and run again: only those two steps are executed, everything else is restored.
5. **Results.**
   ```bash
   pf tables
   pf query "select * from gold.top_customers_per_country where country = 'RO'"
   pf status
   ```
6. **Report.** `pf report pipeline.yml -o report.html`, then open the file. It shows the lineage
   graph, every step, and every quality check.
7. **Next steps.** End with the [roadmap](#roadmap-to-the-final-presentation).

---

## Writing a pipeline

```yaml
name: sales                      # pipeline name (also its folder name inside the lake)
engine: duckdb
vars:                            # use as ${data_dir}; override with `pf run -v data_dir=/other/path`
  data_dir: data

steps:
  - id: raw_orders               # step name = name of the table it produces
    type: source.csv             # what the step does (see `pf steps`)
    path: ${data_dir}/orders.csv # any other key is a setting of that step type
    layer: bronze

  - id: orders
    type: transform.clean
    input: raw_orders            # which step's output it works on
    layer: silver
    dedupe: [order_id]
    checks:
      - {type: not_null, column: customer_id, severity: quarantine}

  - id: revenue
    type: transform.sql
    layer: gold
    sql: SELECT order_date, SUM(amount) AS revenue FROM orders GROUP BY 1   # depends on `orders`: inferred
```

Options every step accepts (any other key is passed to the step type):

| Option | Default | Meaning |
|---|---|---|
| `id`, `type` | required | Table name and step type. Ids must be valid identifiers and not SQL keywords. |
| `input` / `inputs` | inferred from SQL | Upstream step ids. |
| `layer` | – | `bronze`, `silver` or `gold`. Without it the output goes to `lake/_staging`. |
| `checks` | `[]` | Quality checks run on the output. |
| `retries`, `retry_delay` | `0`, `1` | Retries with exponential back-off. |
| `cache` | `true` | `false` = always re-execute. |
| `materialize` | `true` | `false` = do not save to the lake (then it cannot be cached). |
| `enabled` | `true` | Switch a step off. |
| `partition_by` | – | Split the lake output into one folder per value of these columns. |

Variables: `${name}`, `${nested.name}`, `${env:VAR}`, `${env:VAR:default}`, `${today}`, `${now}`.

Pipeline-level options: `max_workers` (parallel steps, default 4), `engine_options: {threads, memory_limit}`,
`lake: {root: ...}`, and `on_success` / `on_failure: {webhook: URL, command: "shell command"}` for notifications.

---

## Step reference

`pf steps` prints the live list, including your plugins.

### Sources

| Type | Settings |
|---|---|
| `source.file` | Any of the formats below, detected from the extension. |
| `source.csv` / `source.json` / `source.parquet` | `path` (file, glob or folder), `options`, `columns`, `where`, `limit`, `add_metadata`, `incremental: {column}` |
| `source.generate` | Synthetic data: `dataset` (`ecommerce.orders`, `ecommerce.customers`, `ecommerce.products`, `clickstream.events`), `rows`, `seed`, `dirty` |
| `source.inline` | `rows: [{...}, ...]` written directly in the YAML |

`incremental: {column: updated_at}` remembers the highest value read (a watermark) and only reads newer rows next time.

### Transforms

| Type | What it does |
|---|---|
| `transform.sql` | Any `SELECT`; other steps are tables. |
| `transform.clean` | snake_case column names, trim spaces, empty text → NULL, `null_values`, `lower` / `upper`, `cast`, `fill`, `drop_null`, `drop`, `dedupe: true \| [keys]` with `order_by` |
| `transform.dedupe` | One row per `keys`; `order_by` decides which one is kept. |
| `transform.join` | `left`, `right`, `on: [cols]`, `how` (inner, left, right, full) without writing SQL. |
| `transform.aggregate` | `group_by`, `metrics: {name: expression}`, `where`, `having` |
| `transform.union` | Stacks all inputs on their common columns. |

### Sinks

| Type | Settings |
|---|---|
| `sink.parquet` / `sink.csv` / `sink.json` | `path`, `mode: overwrite \| append \| merge` (`merge` = update-or-insert on `keys`), `partition_by` |
| `sink.console` | `limit`: prints a preview table. |

---

## Data quality

```yaml
checks:
  - {type: not_null, columns: [id, email]}
  - {type: unique, column: id}
  - {type: range, column: age, min: 0, max: 120, severity: quarantine}
  - {type: accepted_values, column: status, values: [new, paid, shipped]}
  - {type: regex, column: email, pattern: '^[^@\s]+@[^@\s]+$', severity: warn, max_failed_pct: 2}
  - {type: relationship, column: customer_id, to: customers, field: customer_id}   # foreign key
  - {type: expression, expr: "total = quantity * unit_price"}
  - {type: row_count, min: 1000}
  - {type: freshness, column: updated_at, max_age: 24h}
  - {type: schema, columns: {id: BIGINT, amount: DOUBLE}}
  - {type: sql, query: "SELECT COUNT(*) FROM {table} WHERE end_date < start_date"}
```

| Severity | Effect |
|---|---|
| `fail` (default) | The step fails and the steps depending on it are skipped; independent branches continue. |
| `warn` | Recorded and logged; the run goes on. |
| `quarantine` | Failing rows go to `lake/quarantine/<pipeline>/<step>/`; the good rows continue. |

`max_failed_pct` tolerates a percentage of bad rows. Every result is stored and shown by `pf status` and in the report.

---

## Caching and resume

Each step gets a **fingerprint**: a hash of its type, settings, checks and the fingerprints of its inputs.
For file sources it also includes the size and modification time of the files. After a step succeeds, its output
is saved in the lake and the fingerprint is recorded in `.pipeforge/state.db`.

- **Nothing changed** → every step is `cached`; nothing is computed.
- **One SQL statement changed** → that step and the steps after it run; everything else is restored.
- **New input files** → the source and everything after it run.
- **A step failed** → fix it and run again: only the failed branch executes. `--resume` also keeps the results of
  steps that are never cached.
- `--full-refresh` ignores the cache, `pf clean` forgets it, `pf plan` shows what would happen.

Steps at the same level of the dependency graph run in parallel.

---

## Command reference

| Command | What it does |
|---|---|
| `pf run [file]` | Run a pipeline. `--select a,b` runs only those steps and what they need; `--full-refresh`; `--resume`; `-v key=value` overrides a variable. |
| `pf validate [file]` | Check the definition without running it. |
| `pf plan [file]` | Show what would run and what would come from the cache. |
| `pf graph [file]` | Print the dependency graph in Mermaid format (paste into GitHub or mermaid.live). |
| `pf report [file] -o report.html` | Static HTML report: lineage graph, steps of the last run, quality results, run history. |
| `pf preview <file> <step>` | First rows of any step's output. |
| `pf status` | Recent runs, steps of the latest one, quality-check results. |
| `pf tables` | Tables in the lake. |
| `pf query "<sql>"` | SQL over the lake; tables are named `gold.<step>`, `silver.<step>`, ... |
| `pf profile <file>` | Column statistics of a data file: types, nulls, distinct values, min / max. |
| `pf gen-data -o <dir>` | Generate the dirty e-commerce demo dataset. |
| `pf steps [kind]` | List available step types and checks. |
| `pf clean [file]` | Forget the cache of a pipeline. |

`status`, `tables` and `query` look for the project in the current folder; pass `--project <dir>` otherwise.

---

## Extending with plugins

Every `*.py` file in a `plugins/` folder next to the pipeline is loaded automatically.

```python
# plugins/custom.py
from pipeforge import check, step

@step("transform.top_n")
def top_n(ctx):
    """Keep the N largest rows by a column."""
    ctx.engine.sql(ctx.out, f"SELECT * FROM {ctx.input()} ORDER BY {ctx.param('by')} DESC LIMIT {int(ctx.param('n', 10))}")

@check("positive")
def positive(engine, table, c):
    return {"predicate": f"{c['column']} <= 0"}      # SQL that is TRUE for bad rows
```

Then use `type: transform.top_n` or `{type: positive, column: price}` in a pipeline.

---

## How it relates to the course

| Course topic | In this milestone |
|---|---|
| Data science and the values of Big Data | Volume: partitioned Parquet, multi-threaded engine · Variety: CSV, JSON, Parquet · Veracity: quality checks, quarantine · Value: gold tables |
| MapReduce model and patterns | The gold layer is map (clean / project) → shuffle (group by key) → reduce (aggregate). `top_customers_per_country` is the top-N-per-group pattern; joins and distinct counting are the other classics. |
| Hadoop ecosystem | Columnar Parquet files and Hive-style partition folders, as used on HDFS. |

---

## Project layout

```
src/pipeforge/
  cli.py               the pf command line
  config.py            YAML → validated configuration, ${var} substitution
  registry.py          @step / @check plugin registry
  dag.py               dependency inference, execution levels, Mermaid graph
  runner.py            executor: parallel levels, retries, fingerprints, cache, resume
  state.py             SQLite state store
  context.py           what a step function receives
  engines/             base.py (engine contract) · duckdb_engine.py
  steps/               sources.py · transforms.py · sinks.py
  quality/             checks.py · profiler.py
  catalog.py           finds the lake tables for pf tables / pf query
  datagen.py           synthetic dirty datasets
  report.py            HTML report
examples/ecommerce/    the demo pipeline
tests/                 pytest suite
```

---

## Roadmap to the final presentation

| Feature | Course topic |
|---|---|
| Streaming: message broker, event-time windows, watermarks, late data, exactly-once processing, Kafka | Real-time stream analytics (Storm / Flink model) |
| Spark engine: the same pipeline file on a Spark cluster in Docker | In-memory cluster computing, Spark, RDDs |
| Machine learning steps: train, predict, anomaly detection, clustering, model registry | ML for Big Data |
| REST API, interactive dashboard, Prometheus and Grafana monitoring | Visualization, serving |
| Database and REST API sources, Postgres and MySQL sinks, S3 object storage | Distributed platforms, cloud |
| Scheduling and Airflow export | Orchestration |
| PII masking, slowly changing dimensions, sessionization | Ethics and regulations, data modelling |
| Automatic pipeline generation from a folder of files | Usability |
| Scalability benchmarks | Testing |
