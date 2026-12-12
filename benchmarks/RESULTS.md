# Benchmark results

Machine: arm64, 15 logical cores, Python 3.14.8, Darwin.
Pipeline: 3 parquet sources -> clean/dedupe/quarantine -> 3-way join -> 2 gold aggregates (incl. window function), all written to the lake.

## Batch: DuckDB engine, thread scaling

| rows | 1 thr (s) | 2 thr (s) | 4 thr (s) | 8 thr (s) | speed-up | rows/s (best) | cached re-run (s) |
|---|---|---|---|---|---|---|---|
| 100,000 | 0.13 | 0.15 | 0.15 | 0.15 | 1.00x | 767,968 | 0.030 |
| 1,000,000 | 1.21 | 0.72 | 0.50 | 0.38 | 3.21x | 2,658,768 | 0.090 |
| 5,000,000 | 5.99 | 3.31 | 1.94 | 1.30 | 4.60x | 3,842,692 | 0.102 |

## Streaming: micro-batch size vs throughput

100,000 click events, file broker, 1-minute windows, checks + raw sink + exactly-once state.

| max_batch | batches | total (s) | events/s | avg batch latency (ms) |
|---|---|---|---|---|
| 500 | 213 | 3.57 | 27,978 | 17 |
| 2,000 | 53 | 1.37 | 72,994 | 26 |
| 10,000 | 11 | 0.77 | 130,175 | 70 |
| 50,000 | 3 | 0.69 | 144,255 | 231 |
