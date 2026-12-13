# PipeForge — plug-and-play end-to-end data pipelines

**One YAML file → ingestion, cleaning, data-quality gates, a bronze/silver/gold lake, streaming
windows, ML models, a REST API and a dashboard.** Runs on a laptop with zero infrastructure
(DuckDB + a built-in file-based message broker) and scales out to Spark + Kafka by changing one line.

Built as the semester project *"End to end data pipeline"* for the Big Data course (UPB, Master AI),
and designed to be reused: drop it into a hackathon, point it at a folder of files, get a working
pipeline in under a minute.

```bash
make install                                  # venv + dependencies
make demo                                     # generate dirty data, run the e-commerce pipeline
make stream-demo                              # produce 20k click events, process them in windows
make dashboard                                # UI at http://localhost:8501
```

---

## Contents

1. [Architecture](#architecture)
2. [Quick start](#quick-start)
3. [Hackathon cheat sheet](#hackathon-cheat-sheet)
4. [Writing a pipeline](#writing-a-pipeline)
5. [Step reference](#step-reference)
6. [Data quality](#data-quality)
7. [Caching, checkpoints and resume](#caching-checkpoints-and-resume)
8. [Streaming](#streaming)
9. [Machine learning](#machine-learning)
10. [Serving: API and dashboard](#serving-api-and-dashboard)
11. [Orchestration](#orchestration)
12. [Scaling out: Spark, Kafka, S3 (Docker stack)](#scaling-out-spark-kafka-s3-docker-stack)
13. [Extending: your own steps and checks](#extending-your-own-steps-and-checks)
14. [Python API](#python-api)
15. [Tests and benchmarks](#tests-and-benchmarks)
16. [How this maps to the course](#how-this-maps-to-the-course)
17. [Project layout](#project-layout)
18. [What is verified, what is not](#what-is-verified-what-is-not)
19. [Troubleshooting](#troubleshooting)

---

## Architecture

```mermaid
flowchart LR
  subgraph Sources
    F[CSV / JSON / Parquet]
    A[REST APIs]
    D[(Postgres / MySQL / SQLite)]
    K[[Kafka / file broker topics]]
  end
  subgraph PipeForge
    direction TB
    R[Runner<br/>DAG · parallelism · retries<br/>fingerprint cache · resume]
    E{{Engine<br/>DuckDB or Spark}}
    Q[Quality gates<br/>warn · fail · quarantine]
    S[Stream job<br/>event-time windows · watermark<br/>exactly-once state]
    M[ML steps<br/>train · predict · anomaly · cluster]
  end
  subgraph Lake[Medallion lake - Parquet on disk / S3]
    B[(bronze)] --> SI[(silver)] --> G[(gold)]
    QU[(quarantine)]
  end
  subgraph Serving
    API[REST API + /metrics]
    UI[Streamlit dashboard]
    W[(Warehouse / exports)]
    MR[Model registry]
  end
  F & A & D --> R
  K --> S
  R --- E
  R --> Q --> Lake
  S --> Lake
  R --> M --> MR
  Lake --> API & UI & W
  ST[(State store - SQLite<br/>runs · checks · offsets · watermarks)] -.-> R & S & API & UI
  API --> P[Prometheus + Grafana]
```

Key ideas:

| Idea | What it means |
|---|---|
| **Declarative** | A pipeline is a list of steps in YAML. Dependencies are inferred from the SQL. |
| **Engine abstraction** | Steps talk to an `Engine` interface. `engine: duckdb` (default) or `engine: spark` run the same file. |
| **Everything is a plugin** | Every source, transform, sink, ML step and quality check is a registered Python function. Drop a file in `plugins/` to add your own. |
| **Medallion lake** | Step outputs are stored as Parquet under `lake/<bronze\|silver\|gold>/<pipeline>/<step>/`. |
| **Fingerprint cache** | Each step has a hash of its config + inputs. Unchanged steps are restored from the lake, so a failed run continues where it stopped and re-runs are incremental. |
| **Quality gates** | Declarative checks on any step; bad rows can be *quarantined* instead of failing the run. |
| **Exactly-once streaming** | Offsets, window buffers and the batch counter are committed in one transaction; output files have deterministic names, so a replayed batch overwrites itself. |

---

## Quick start

Requirements: Python ≥ 3.10. Nothing else for the default mode. (Docker only for Kafka / Spark / S3 / Postgres / Grafana.)

```bash
python3 -m venv .venv
.venv/bin/pip install -e ".[all]"
source .venv/bin/activate          # so `pf` is on your PATH
```

### Batch demo

```bash
cd examples/ecommerce
pf gen-data -o data --rows 50000   # orders.csv, customers.json, products.parquet (deliberately dirty)
pf run pipeline.yml                # bronze → silver → gold → ML → exports
pf run pipeline.yml                # again: everything comes from the cache (milliseconds)
pf status                          # runs, steps, quality checks
pf tables                          # what is in the lake
pf query "select * from gold.daily_revenue order by order_date limit 5"
pf report pipeline.yml -o report.html   # static HTML report with the lineage graph
pf dashboard                       # http://localhost:8501
```

### Streaming demo

```bash
cd examples/clickstream
pf produce --topic clicks --total 20000        # synthetic click events (late + malformed ones included)
pf stream stream.yml --idle-exit --drain       # windowed aggregation with watermark + dead-letter queue
pf run sessions.yml                            # batch job over what the stream landed (sessions, funnel)
pf query "select * from gold.page_views_1m order by window_start limit 10"
```

For a live feel use two terminals: `pf produce --rate 200 --total 100000` in one, `pf stream stream.yml` in the other,
and the *Streaming* page of the dashboard.

---

## Hackathon cheat sheet

```bash
pf auto path/to/data -o pipeline.yml --run     # profile every file, generate + run a full pipeline
pf profile path/to/file.csv                    # types, nulls, distinct, min/max per column
pf init myproject --template ml                # scaffold: pipeline.yml + plugins/ (templates: batch | stream | ml)
pf steps                                       # list every step type and check
pf plan                                        # what will run, what is cached
pf preview pipeline.yml <step> -n 20           # peek at any step's output
pf run -v rows=1000                            # override a variable
pf run --select gold_table                     # only this step and what it needs
pf serve                                       # REST API (http://localhost:8000/docs)
```

`pf auto` infers: a bronze source and a cleaned silver table per file, primary-key and not-null checks,
foreign-key (`relationship`) checks between tables that share an id column, and a gold aggregate per
low-cardinality dimension. All generated checks are `severity: warn`, so the first run never blocks.

---

## Writing a pipeline

```yaml
name: sales                      # pipeline name (also the folder name inside the lake)
engine: duckdb                   # duckdb | spark
vars:                            # ${var} anywhere below; override with `pf run -v data_dir=/mnt/x`
  data_dir: data
schedule: "0 * * * *"            # optional cron, used by `pf schedule` and the Airflow export
on_failure: {webhook: "${env:SLACK_WEBHOOK:}"}   # optional notification (webhook and/or command)

steps:
  - id: raw_orders               # becomes a table name: letters, digits, underscore
    type: source.csv             # <kind>.<name>, see `pf steps`
    path: ${data_dir}/orders.csv # any key that is not a step option is a parameter of the step type
    layer: bronze                # bronze | silver | gold → where the output is stored in the lake

  - id: orders
    type: transform.clean
    input: raw_orders
    layer: silver
    dedupe: [order_id]
    checks:
      - {type: not_null, column: customer_id, severity: quarantine}

  - id: revenue
    type: transform.sql
    layer: gold
    sql: SELECT order_date, SUM(amount) AS revenue FROM orders GROUP BY 1    # dependency on `orders` is inferred
```

Step options (everything else goes to the step type as a parameter):

| Option | Default | Meaning |
|---|---|---|
| `id`, `type` | required | Table name and step type. |
| `input` / `inputs` | inferred from SQL | Upstream step ids. |
| `layer` | – | `bronze`, `silver` or `gold`. Without it the output goes to `lake/_staging`. |
| `checks` | `[]` | Data-quality checks run on the output. |
| `retries`, `retry_delay` | `0`, `1` | Retries with exponential back-off (for flaky APIs / databases). |
| `cache` | `true` | `false` = always re-execute. |
| `materialize` | `true` | `false` = do not persist (then it cannot be cached). |
| `enabled` | `true` | Switch a step off. |
| `partition_by` | – | Hive-partition the lake output by these columns. |

Variables: `${name}`, `${nested.name}`, `${env:VAR}`, `${env:VAR:default}`, `${today}`, `${now}`.

---

## Step reference

Run `pf steps` for the live list (it includes your plugins).

### Sources

| Type | Parameters |
|---|---|
| `source.file` / `source.csv` / `source.json` / `source.parquet` | `path` (file, glob or directory), `options`, `columns`, `where`, `limit`, `add_metadata`, `incremental: {column}` |
| `source.http` | `url`, `method`, `headers`, `params`, `json`, `records_path`, `pagination: {type: page\|offset\|next_url, param, size_param, size, next_path, max_pages}` |
| `source.database` | `connection` (`postgres://…`, `mysql://…`, `sqlite:///file`, or a `.db`/`.duckdb` file), `table` or `query` (tables as `src.<table>`), `incremental` |
| `source.topic` | `topic`, `broker`, `max_messages` — drains new messages from Kafka / the file broker as a batch |
| `source.generate` | `dataset` (`ecommerce.orders\|customers\|products`, `clickstream.events`), `rows`, `seed`, `dirty` |
| `source.inline` | `rows: [{…}, …]` |
| `source.python` | `callable: "file.py:function"`, `kwargs` → returns a pandas DataFrame |

`incremental: {column: updated_at}` remembers the highest value seen (a *watermark* in the state store) and
only reads newer rows next time. Pair it with a sink in `append` or `merge` mode.

### Transforms

| Type | What it does |
|---|---|
| `transform.sql` | Any `SELECT`; other steps are tables. |
| `transform.clean` | snake_case column names, trim, empty→NULL, `null_values`, `lower`/`upper`, `cast`, `fill`, `drop_null`, `drop`, `dedupe: true \| [keys]` + `order_by` |
| `transform.dedupe` | One row per `keys`, `order_by` decides which. |
| `transform.join` | `left`, `right`, `on: [cols]`, `how` — no SQL needed. |
| `transform.aggregate` | `group_by`, `metrics: {name: expr}`, `where`, `having` |
| `transform.union` | `UNION ALL` of all inputs on common columns. |
| `transform.mask` | PII protection: `columns: {email: hash, name: redact, phone: partial, ip: null, ssn: drop}` |
| `transform.sessionize` | Session ids from an event log: `user`, `ts`, `gap: 30m` |
| `transform.scd2` | Slowly Changing Dimension type 2: `keys`, `track` → `valid_from`, `valid_to`, `is_current` |
| `transform.python` | `callable: "file.py:function"` receives the inputs as pandas DataFrames. |

### Sinks

| Type | Parameters |
|---|---|
| `sink.parquet` / `sink.csv` / `sink.json` | `path`, `mode: overwrite \| append \| merge` (`merge` = upsert on `keys`), `partition_by` |
| `sink.database` | `connection`, `table`, `mode: overwrite \| append` |
| `sink.topic` | `topic`, `broker`, `key` — publish rows as JSON messages |
| `sink.console` | `limit` — print a preview |

### Machine learning

| Type | Parameters |
|---|---|
| `ml.train` | `target`, `features`, `exclude`, `task: auto\|classification\|regression`, `model: random_forest\|gradient_boosting\|linear`, `name`, `test_size`, `max_rows` |
| `ml.predict` | `model` (registry name), `version` (default latest) |
| `ml.anomaly` | Isolation Forest: `columns`, `contamination` |
| `ml.cluster` | K-Means: `columns`, `k` |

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
| `fail` (default) | The step fails, downstream steps are skipped, other branches continue. |
| `warn` | Recorded and logged, the run goes on. |
| `quarantine` | Failing rows are moved to `lake/quarantine/<pipeline>/<step>/`, the good rows continue. |

`max_failed_pct` tolerates a percentage of bad rows. All results are stored and shown by `pf status`,
the dashboard, the HTML report, `/runs/{id}` and as Prometheus metrics.

---

## Caching, checkpoints and resume

Every step gets a **fingerprint** = hash(step type + parameters + checks + engine + fingerprints of its inputs
\[+ size/mtime of input files for file sources\]). After a step succeeds its output is written to the lake and the
fingerprint is recorded in `.pipeforge/state.db`.

* **Re-run with no changes** → every step is `cached`, nothing is computed.
* **Change one SQL statement** → that step and its descendants run, everything else is restored.
* **New input files arrive** → the file signature changes, the source and its descendants run.
* **A step fails** → fix it and `pf run` again: finished steps are restored, only the failed branch executes.
  `--resume` additionally keeps the results of non-deterministic steps (APIs, databases, topics) from the failed run.
* `--full-refresh` ignores the cache; `pf clean` forgets it; `pf plan` shows what would happen.

Steps of the same DAG level run in parallel (`max_workers`, default 4).

---

## Streaming

A streaming job is a YAML file with `kind: stream` (see [`examples/clickstream/stream.yml`](examples/clickstream/stream.yml)):

```yaml
name: clickstream
kind: stream
broker: {type: file, path: .pipeforge/broker}      # or {type: kafka, bootstrap: "localhost:19092"}
source: {topic: clicks, max_batch: 3000, poll_interval: 1s}
event_time: ts                 # column holding the event timestamp (string/timestamp or epoch ms)
watermark: 15s                 # allowed lateness
transform: SELECT *, action = 'purchase' AS is_purchase FROM batch      # optional SQL per micro-batch
checks: [{type: not_null, column: user_id}]                             # failing rows → dead letter
dead_letter: {topic: clicks_dlq}                                        # or {path: some/dir}
raw_sink: {path: lake/bronze/clickstream/events, partition_by: [event_date]}
windows:
  - name: page_views_1m
    size: 1m
    group_by: [page]
    metrics: {views: COUNT(*), unique_users: COUNT(DISTINCT user_id)}
    alert: {where: "views > 1200", topic: traffic_alerts}
```

How it works:

* **Brokers.** `FileBroker` is a miniature Kafka on the local disk (topics, partitions by key hash, append-only
  logs with an offset index, safe across processes). `KafkaBroker` talks to real Kafka/Redpanda. Same job file.
* **Event time and watermarks.** Rows are bucketed by their own timestamp. The watermark is
  `min over partitions(max event time seen) − allowed lateness`; a window is emitted once it ends before the watermark.
  Rows arriving for an already-emitted window are counted as *late* and excluded from that window (they are still in the raw sink).
* **Dead-letter queue.** Malformed JSON, unparseable timestamps and rows failing checks never break the stream.
* **Exactly-once.** Offsets, window buffers and the batch id live in one DuckDB state file and are committed in a
  single transaction per micro-batch. Output files are named after the batch id, so a batch that is replayed after
  a crash overwrites its own files. The test suite kills a batch mid-way and verifies no event is lost or duplicated.
  (Dead-letter and alert *topics* are at-least-once.)
* **Operations.** Per-batch metrics (rows, dead, late, lag, latency) go to the state store → dashboard and `/metrics`.

`spark_jobs/clickstream_streaming.py` is the same job written for Spark Structured Streaming on the cluster.

---

## Machine learning

```yaml
  - id: return_model
    type: ml.train
    input: order_items
    name: return_risk
    target: is_returned
    features: [category, country, payment_method, quantity, unit_price]
    model: gradient_boosting

  - id: open_orders_risk
    type: ml.predict
    inputs: [open_orders, return_model]     # second input only orders the steps
    model: return_risk
```

`ml.train` builds a scikit-learn pipeline (imputation, scaling, one-hot encoding + the estimator), evaluates it
on a hold-out set, and registers a new **version** under `models/<name>/v<N>/` (`model.joblib` + `meta.json` with
features and metrics). Models are listed in the dashboard and served online by `POST /predict/<name>`.

---

## Serving: API and dashboard

```bash
pf serve --project examples/ecommerce        # http://localhost:8000/docs
pf dashboard --project examples/ecommerce    # http://localhost:8501
```

| Endpoint | Purpose |
|---|---|
| `GET /tables` | Lake catalog |
| `GET /tables/{layer}/{name}?limit=&offset=&order_by=col:desc&<col>=<value>` | Rows with equality filters |
| `GET /tables/{layer}/{name}/schema` · `/profile` | Schema and column statistics |
| `POST /query` `{"sql": "SELECT …"}` | Read-only SQL over `gold.*`, `silver.*`, `bronze.*`, `quarantine.*` |
| `GET /runs` · `/runs/{id}` · `/pipelines` | Run history, steps, quality results, DAGs |
| `GET /models` · `POST /predict/{model}` `{"rows": [...]}` | Model registry and online inference |
| `GET /stream` | Streaming batch metrics |
| `GET /metrics` | Prometheus exposition |

Set `PF_API_KEY` to require an `X-API-Key` header. `/query` only accepts a single `SELECT`, but treat the API as a
developer tool: it binds to `127.0.0.1` by default; do not expose it to untrusted networks.

Dashboard pages: **Overview** (runs, durations), **Lineage** (DAG coloured by layer or last status),
**Data quality**, **Data explorer** (preview, charts, profile, SQL), **Streaming** (throughput, lag, windows), **Models**.

---

## Orchestration

```bash
pf schedule pipeline.yml --every 10m              # built-in scheduler (also --cron "*/5 * * * *", or `schedule:` in the YAML)
pf export-airflow pipeline.yml -o dags/sales.py   # Airflow DAG, one task per step
```

The Airflow DAG runs `pf run <file> --select <step>` per task; thanks to the fingerprint cache each task only
computes its own step and restores the rest, so tasks are independently retryable.

To try it in a real Airflow (image = Airflow 2.10 + `pf` in its own virtualenv):

```bash
docker compose build airflow
docker compose run --rm airflow bash -c "pf export-airflow /workspace/examples/ecommerce/pipeline.yml -o /opt/airflow/dags/ecommerce.py"
docker compose --profile airflow up -d            # UI: http://localhost:8082 (password: docker compose logs airflow | grep -i password)
docker compose exec airflow airflow dags unpause ecommerce
docker compose exec airflow airflow dags trigger ecommerce
```

Generate the DAG *inside* the container so it contains container paths (`/workspace/...`).

---

## Scaling out: Spark, Kafka, S3 (Docker stack)

Nothing below is needed for the default mode.

```bash
docker compose build pipeforge                       # one image: pf + PySpark 3.5 + Java 17
docker compose --profile kafka up -d                 # Redpanda (Kafka API on localhost:19092) + console :8080
docker compose --profile spark up -d                 # Spark master (:8081) + 2 workers
docker compose --profile storage up -d               # SeaweedFS S3 API (:9000) + Postgres (:5432) + MySQL (:3306)
docker compose --profile airflow up -d               # Airflow (:8082), see Orchestration
docker compose --profile app --profile monitoring up -d   # API :8000, dashboard :8501, Prometheus :9090, Grafana :3000

# the same pipeline file on the Spark cluster
docker compose run --rm pipeforge pf run examples/ecommerce/pipeline.yml --engine spark --full-refresh

# streaming through real Kafka
pip install -e ".[kafka]"
cd examples/clickstream && rm -rf .pipeforge/stream          # a job's checkpoint is bound to its broker
pf produce --kafka localhost:19092 --topic clicks --total 20000
pf stream stream.yml --idle-exit --drain -v 'broker={"type": "kafka", "bootstrap": "localhost:19092"}'

# the same stream on the Spark cluster (Structured Streaming)
docker compose run --rm pipeforge spark-submit --master spark://spark-master:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 --conf spark.jars.ivy=/tmp/ivy \
    spark_jobs/clickstream_streaming.py --bootstrap redpanda:9092 --once
```

* **Spark**: `engine: spark` + `engine_options: {master: "spark://spark-master:7077", conf: {...}}` (or the
  `SPARK_MASTER` env var, already set in the containers). The repository is mounted at `/workspace` in every
  container, so driver and executors see the same paths — the shared volume plays the role of HDFS/S3.
* **Kafka**: `pip install -e ".[kafka]"`, then `broker: {type: kafka, bootstrap: "localhost:19092"}`.
* **S3 lake** (DuckDB engine; SeaweedFS in the stack, any S3-compatible store works): `lake: {root: "s3://lake"}` and
  `engine_options: {s3: {endpoint: "localhost:9000", access_key_id: pipeforge, secret_access_key: pipeforge123, url_style: path, use_ssl: false}}`.
* **Postgres**: `connection: postgres://pipeforge:pipeforge@localhost:5432/warehouse` in `source.database` / `sink.database`.
  **MySQL**: `mysql://pipeforge:pipeforge@127.0.0.1:3306/shop`.
  On the Spark engine add the JDBC driver: `engine_options: {conf: {spark.jars.packages: "org.postgresql:postgresql:42.7.4", spark.jars.ivy: /tmp/ivy}}`.
* **Monitoring**: Prometheus at http://localhost:9090, Grafana at http://localhost:3000 (anonymous admin, dashboard "PipeForge").

---

## Extending: your own steps and checks

Any `*.py` file in a `plugins/` folder next to the pipeline is loaded automatically
(or list files/modules under `plugins:` in the YAML; installed packages can use the `pipeforge.plugins` entry point).

```python
# plugins/custom.py
from pipeforge import check, step

@step("transform.top_n")
def top_n(ctx):
    """Keep the N largest rows by a column. Params: by, n."""
    ctx.engine.sql(ctx.out, f"SELECT * FROM {ctx.input()} ORDER BY {ctx.param('by')} DESC LIMIT {int(ctx.param('n', 10))}")

@check("positive")
def positive(engine, table, c):
    return {"predicate": f"{c['column']} <= 0"}          # SQL that is TRUE for bad rows
```

A step function receives a `ctx` with: `ctx.engine` (see `engines/base.py`), `ctx.out` (the table it must create),
`ctx.input(i)` / `ctx.inputs`, `ctx.param(name, default)`, `ctx.path(p)`, `ctx.store`, `ctx.log`, `ctx.cfg`.
Return a dict to attach metrics to the run. Sinks (`sink.*`) create no table.

A check returns either `{"predicate": "<SQL true for bad rows>"}` (row-level, can be quarantined) or
`{"passed": bool, "detail": str}` (table-level).

---

## Python API

```python
from pipeforge import Runner, load_config

runner = Runner(load_config("pipeline.yml", {"rows": 1000}))
result = runner.run()
print(result.ok, result.step("orders")["rows"])
df = runner.engine.to_pandas(runner.table("revenue"))     # any step output as pandas
runner.close()
```

---

## Tests and benchmarks

```bash
make test       # 34 tests: config, DAG, cache/resume, every step type, quality, streaming crash recovery, API, CLI, dashboard
make bench      # writes benchmarks/RESULTS.md
```

Results on the development machine (Apple Silicon, 15 cores) — see [`benchmarks/RESULTS.md`](benchmarks/RESULTS.md):

| Batch pipeline (DuckDB) | 1 thread | 8 threads | speed-up | cached re-run |
|---|---|---|---|---|
| 1,000,000 orders | 1.21 s | 0.38 s | 3.2× | 0.09 s |
| 5,000,000 orders | 5.99 s | 1.30 s | 4.6× | 0.10 s |

| Streaming (100k events) | `max_batch` 500 | 2,000 | 10,000 | 50,000 |
|---|---|---|---|---|
| events/s | 28k | 73k | 130k | 144k |
| avg batch latency | 17 ms | 26 ms | 70 ms | 231 ms |

The streaming table is the classic throughput/latency trade-off of micro-batching.

---

## How this maps to the course

| Course topic | Where it shows up |
|---|---|
| Distributed platforms, cloud, datacenters | Docker stack: Spark master/workers, Redpanda, S3 object store; engine abstraction laptop ↔ cluster |
| The V's of Big Data | Volume: benchmarks to millions of rows, partitioned Parquet · Velocity: streaming job · Variety: CSV/JSON/Parquet/API/DB/topics · Veracity: quality gates, quarantine, dead-letter · Variability: schema checks, `union_by_name` · Visualization: dashboard, report · Value: gold marts, ML |
| MapReduce model and patterns | The gold layer is map (clean/project) → shuffle (group by key) → reduce (aggregate); joins, top-N per group, distinct counting, sessionisation are the classic patterns, expressed in SQL and executed in parallel by DuckDB or distributed by Spark |
| Hadoop ecosystem | Columnar Parquet files, hive-style partition directories, a shared file system/object store as the lake |
| In-memory cluster computing, Spark, RDDs | `engines/spark_engine.py` (cached DataFrames = lineage-backed, recomputable datasets), `spark_jobs/` |
| ML for Big Data | `ml.*` steps, model registry, batch and online scoring |
| Real-time stream analytics (Storm/Flink model) | `streaming/`: event time, tumbling windows, watermarks, late data, exactly-once state, dead-letter queue |
| Ethics, regulations, data economy | `transform.mask` (pseudonymisation/redaction before analytics), quarantine and lineage for auditability, API key, read-only SQL |

---

## Project layout

```
src/pipeforge/
  cli.py               pf command line
  config.py            YAML → validated config, ${var} interpolation
  registry.py          @step / @check plugin registry, plugin loading
  dag.py               dependency inference, topological levels, Mermaid
  runner.py            executor: parallel levels, retries, fingerprints, cache, resume, hooks
  state.py             SQLite state store
  context.py           what a step function receives
  engines/             base.py (contract) · duckdb_engine.py · spark_engine.py
  steps/               sources.py · transforms.py · sinks.py · ml.py
  quality/             checks.py · profiler.py
  streaming/           broker.py (File/Kafka) · job.py (windows, watermark, exactly-once) · producer.py
  orchestration/       scheduler.py · airflow.py
  serving/             api.py (FastAPI) · dashboard.py (Streamlit)
  catalog.py           lake discovery, SQL views
  autopipe.py          `pf auto`
  scaffold.py          `pf init`
  datagen.py           synthetic dirty datasets
  report.py            static HTML report
examples/ecommerce/    batch: 3 formats → silver → gold → ML → exports
examples/clickstream/  stream.yml (real time) + sessions.yml (batch over the stream's output)
spark_jobs/            Spark Structured Streaming version of the clickstream job
benchmarks/            bench.py, RESULTS.md
docker/, Dockerfile, docker-compose.yml     Kafka, Spark, S3, Postgres, Prometheus, Grafana
tests/                 pytest suite
CHECKPOINT.md          build log: design decisions, status, what is verified
```

---

## What is verified, what is not

Checked during the build (Nov 2026, macOS arm64, Python 3.14 locally, Python 3.11 + Spark 3.5.3 + Java 17 in Docker):

| Area | Status |
|---|---|
| DuckDB engine, all step types, quality gates, cache/resume, CLI, `pf auto`, `pf init`, scheduler | ✅ automated tests (`make test`, 34 tests) + both demos |
| Streaming with the file broker, restart and crash recovery, exactly-once reconciliation | ✅ automated tests + demo |
| REST API, dashboard (every page renders) | ✅ automated tests (FastAPI TestClient, Streamlit AppTest) |
| **Spark engine on the Docker cluster** (master + 2 workers): the e-commerce pipeline as it was then (19 steps; it now has 22) | ✅ run manually on the earlier version |
| **Kafka (Redpanda)**: `pf produce --kafka` + `pf stream` with the Kafka broker, totals reconcile | ✅ run manually |
| **Spark Structured Streaming job** reading Kafka on the cluster | ✅ run manually (same 19,762 valid events as the built-in job) |
| **Postgres** `source.database` / `sink.database`, **S3 lake** (SeaweedFS) with the DuckDB engine | ✅ run manually |
| **Prometheus + Grafana**: Prometheus scrapes `/metrics` (target `up`), Grafana provisions the datasource and the PipeForge dashboard and returns data for its panels | ✅ run manually |
| **Airflow**: generated DAG loaded by a real Airflow 2.10 scheduler, triggered, all 19 tasks of the earlier e-commerce pipeline succeeded; each task computed only its own step (the rest came from the cache) | ✅ run manually |
| **MySQL** `source.database` (table, query, incremental) and `sink.database` (append) | ✅ run manually |
| **Spark engine with JDBC** (Postgres read + write on the cluster) | ✅ run manually |
| Spark engine with an S3 lake (needs `hadoop-aws` and `s3a://` paths) | ⚠️ not supported out of the box, not executed |

Known limits (honest list):

* `ml.*` steps collect data to the driver (pandas + scikit-learn); use `max_rows` on big tables. Fine for gold-layer feature tables, not for training on billions of rows.
* The built-in stream job is a single process (one consumer). For horizontal scaling use the Spark Structured Streaming job.
* An idle partition holds the watermark back (windows wait); `--drain` flushes on exit.
* On object stores an `overwrite` replaces files in place and may leave partitions that no longer exist.
* `transform.scd2` does not handle schema changes of the tracked table.
* Airflow export: a task re-runs any non-cacheable ancestor of its step (API / database / topic sources, `transform.scd2`, `transform.python`, `ml.predict`). Put such steps at the edges or land their output with a sink first.
* The API's `/query` is filtered to single `SELECT`s but is not a security boundary.

---

## Troubleshooting

| Symptom | Fix |
|---|---|
| `step id 'x' is a reserved SQL keyword` | Step ids become table names; rename (`order` → `orders`). |
| `Unknown variable '${x}'` | Define it under `vars:` or pass `-v x=...`. |
| A step is `cached` but you want it to run | `pf run --full-refresh`, or `cache: false` on the step, or `pf clean`. |
| `on:` in `transform.join` behaves oddly in other YAML tools | YAML 1.1 reads bare `on` as `true`; PipeForge handles it, quoting `"on"` is also fine. |
| Spark engine: `pip install 'pipeforge[spark]'` error or Java errors | Spark 3.5 needs Java 8/11/17 (Spark 4: 17/21). Use the Docker image, which ships Java 17. |
| `checkpointed state for a different broker/topic` | A stream job's offsets belong to one broker. Delete `.pipeforge/stream/<job>.duckdb` or rename the job. |
| Stream shows no windows | Windows are emitted when the watermark passes them; with few events use `--drain` to flush on exit. |
| `pf dashboard` / `pf status` look at the wrong folder | Pass `--project <dir>` or set `PF_PROJECT`. |
