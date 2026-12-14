# Project 6 - Exploring Data Processing at Scale

**Scaling Out or Scaling Smart? Data Processing, Storage and Learning from One Machine to a
Cluster on up to 132 Million Amazon Reviews**

Zuhao Zhang (zuzha23@student.sdu.dk) - M.Sc. Software Engineering, University of Southern Denmark.
Course project for Machine Learning and Big Data Analytics, December 2026.
Dataset: [Amazon Reviews 2023](https://amazon-reviews-2023.github.io/) (McAuley Lab).

The report is [`report/report.pdf`](report/report.pdf) (LaTeX source in `report/`).

The project has two stages:

1. **One machine** (`scalebench/`): 17.2 million Movies and TV reviews on a 16-thread desktop with
   24 GB of memory. Five dataframe engines, four storage layouts, six optimisations, three
   visualisation libraries and three ways to train a sentiment classifier.
   Results in `results/`, figures in `figures/`.
2. **Cluster and cloud database** (`cluster/`): 132 million reviews (Home and Kitchen + Clothing,
   Shoes and Jewelry) on SDU's UCloud. Spark on 1, 2 and 4 nodes of 16 vCPU / 48 GB, DuckDB and
   Polars on one node of the same type, a PostgreSQL server, distributed logistic regression and
   k-means user segmentation. Results in `results/cluster/`, figures in `figures/cluster/`, how to
   run it in [`cluster/UCLOUD.md`](cluster/UCLOUD.md).

## Main findings

| | |
|---|---|
| Single machine | Polars and DuckDB answer every query on 17M reviews in under 2 s, about 10x faster than pandas; local Spark is slowest at every size. Parquet is 6-14x faster than CSV. |
| Spark cluster | 1 -> 4 nodes speeds the heavy queries up 3.2-3.9x, weak-scaling efficiency 0.81-1.30. |
| Single node vs cluster | On all 132M reviews, DuckDB on **one** node beats Spark on **four** nodes on 5 of 7 queries and is 8-9x cheaper in node-seconds. |
| Learning | The cluster pays off here: logistic regression on 122M reviews takes 815 s on 1 node and 142 s on 4 (same AUC); k-means on 13.5M users 114 s -> 30 s, 7 interpretable segments. |
| Cloud database | PostgreSQL (default settings) is 16-90x slower than DuckDB on Parquet at 33M reviews, needs 2.5 min to load and 3x the storage; indexes do not help these scans. |

All numbers are medians of three runs (learning: single runs); raw records are in the `.jsonl` files.

---

# Stage 1: the single-machine benchmark (`scalebench`)

`scalebench` is an end-to-end pipeline plus a benchmark harness. It turns the raw review
dump into clean columnar tables, runs the same six analytical queries in five engines over
growing subsets of the data, and measures time, peak memory, storage cost, query latency and
chart rendering.

## How the code answers the brief

| Brief | Where | Output |
|---|---|---|
| Public dataset, end-to-end pipeline | `data/download.py` -> `data/ingest.py` -> `data/subsets.py` -> `viz/aggregate.py` -> `viz/dashboards.py` | clean Parquet, nested subsets, cube, dashboards |
| Compare Pandas, Polars, DuckDB, Dask, PySpark as data grows | `engines/*`, `bench.py` suite `engines` | `figures/engines_time`, `engines_memory` |
| Compare storage / access approaches | `data/subsets.py`, suite `storage` | `figures/storage_size`, `storage_time`: CSV vs Parquet (zstd, snappy) vs year-partitioned Parquet; chunked (Pandas) and streamed (Polars) access |
| Interactive visualisations, compare libraries | `viz/dashboards.py`, `viz/viz_bench.py` | the same dashboard in Plotly, Bokeh, HoloViews; `figures/viz_scaling` |
| Scalability experiments: time, memory, latency, visualisation performance | `bench.py`, `viz/aggregate.py`, `viz/viz_bench.py` | all figures, `results/tables/` |
| At least one optimisation strategy | suite `optim`, `viz/aggregate.py`, `ml/` | `figures/optim_speedup`, `threads`, `dashboard_latency`, `ml_cache`: lazy evaluation, column projection, partition pruning, parallelism, pre-aggregation, caching |
| Report: describe the data | `eda.py` | `figures/eda_overview`, `results/eda_facts.json` |
| Report: the models used | `ml/` | `figures/ml_scaling`, `ml_cache`: sentiment classifier trained four ways at every scale |

## Run it

Needs Python 3.11+ and, for PySpark, a JDK (17 or 21) on the PATH.
**On Windows, run everything inside WSL2 (Ubuntu)**: PySpark on native Windows needs extra
Hadoop binaries (winutils) and tends to fail when writing files; under WSL2 it works as on
Linux. Keep the project inside the WSL file system (`~/...`), not under `/mnt/c/`, or every
file read goes through a slow translation layer and the benchmark measures that instead.

```bash
pip install -r requirements.txt
python -m playwright install chromium     # only for the render-time benchmark
python -m scalebench.pipeline --synth     # 3M synthetic rows: proves the setup works (~2 h)
python -m scalebench.pipeline             # the real thing: category and scales from config.toml (~4 h)
```

`python -m scalebench.pipeline --list` shows the steps; `--from STEP` resumes, `--only STEP ...`
runs single steps. Each step can also be run on its own:

```bash
python -m scalebench.data.download      # raw .jsonl into data/raw/ (Hugging Face; UCSD as fallback)
python -m scalebench.data.ingest        # -> data/clean/{reviews,meta}.parquet
python -m scalebench.data.subsets       # -> data/subsets/n<rows>/ in four layouts + manifest.json
python -m scalebench.eda                # -> figures/eda_overview, results/eda_facts.json
python -m scalebench.check              # every engine x layout must give identical answers
python -m scalebench.bench              # -> results/runs.jsonl  (--suite, --engines, --max-rows, --fresh)
python -m scalebench.viz.aggregate      # -> data/agg/, results/latency.json
python -m scalebench.viz.dashboards     # -> figures/dashboards/{plotly,bokeh,holoviews}.html
python -m scalebench.viz.viz_bench      # -> results/viz.jsonl
python -m scalebench.ml.prepare         # -> data/ml/  training sets per scale + validation and test sets
python -m scalebench.ml.tune            # -> results/ml_tuning.json  lambda chosen on the validation set
python -m scalebench.ml.convergence     # -> results/ml_convergence.json  Spark maxIter vs AUC
python -m scalebench.ml.bench           # -> results/ml.jsonl  (--trainers, --max-rows, --fresh)
python -m scalebench.analyze            # -> figures/*.pdf|png, results/tables/*.csv, results/summary.md
```

`config.toml` sets the category, subset sizes, repeats, timeouts, the memory cap and the ML
settings. `SCALEBENCH_CONFIG=/path/to/other.toml` runs with another config (useful for a small
test run in a separate folder). Disk: budget roughly 5x the uncompressed JSON size of the category (Movies_and_TV: ~50 GB).

**Before the real run:** close other programs, plug the laptop in and use the same power mode
throughout, and don't use the machine heavily while it runs; background load shows up as noise
in the timings. The benchmarks resume, so it is fine to run them over several nights.

## The workload

| | Query | Stresses |
|---|---|---|
| Q1 | count + mean helpful votes of verified 5-star reviews from 2020 with >= 5 helpful votes | predicate pushdown, partition pruning |
| Q2 | per (year, rating): count, mean helpful votes, share verified | scan speed, column projection |
| Q3 | 100 most active users with their mean rating | high-cardinality hash aggregation, memory |
| Q4 | distinct users and distinct items per year | exact count-distinct |
| Q5 | per rating: mean review length, share containing "great" | string processing on the widest column |
| Q6 | 20 stores with most reviews, mean rating and price (reviews JOIN meta) | hash join + aggregation |

## The ML stage

Task: classify a review as positive (4-5 stars) or negative (1-2 stars) from its title and text;
3-star reviews are left out. The classes are imbalanced (about 85 % positive in most
categories), so the report should lead with ROC AUC and balanced accuracy, not accuracy.

Model, identical in every trainer: hashed unigrams (2^18 buckets) -> TF-IDF -> L2 normalisation
-> L2-regularised logistic regression, with the regularisation translated so all trainers
minimise the same objective.

| Trainer | How | Shows |
|---|---|---|
| `sklearn` | scikit-learn, all in memory, L-BFGS | the single-machine baseline; where it runs out of memory |
| `sgd_stream` | scikit-learn, reads the file in batches, averaged SGD (`partial_fit`) | out-of-core learning: flat memory, same accuracy |
| `spark` | Spark ML Pipeline (RegexTokenizer, HashingTF, IDF, Normalizer, LogisticRegression) | the distributed engine on one machine |
| `spark_grid_nocache` / `_cache` | 4 models over a regularisation grid, featurised data recomputed vs persisted | the caching optimisation on an iterative workload |

The test set (sample_key >= 990,000, capped at 100k rows) is the same for every trainer and
scale, and never part of any training set, so the AUC-vs-size curve is a clean learning curve.
A separate validation set (980,000 <= sample_key < 990,000) is used only to choose lambda
(`ml.tune`); every trainer then uses that value. Training sets up to 3M reviews are trained
three times to show the run-to-run spread; larger ones once.
The regularisation sweep records the test AUC per value but does not use it to pick a model
(that would leak the test set).

On synthetic data with a planted sentiment signal, scikit-learn, streaming SGD and Spark reached
the same AUC (within 0.002). On the real reviews (262k hashed features) they did not: Spark's
L-BFGS stops at `max_iter` far from convergence (see below), while both scikit-learn trainers
agree (AUC 0.986).

Spark's LogisticRegression already caches its input during a single fit, so caching does not
speed up one training run. The gain comes from re-using the featurised data across several
fits, which is what the sweep measures.

## Method notes (these belong in the report's method section)

- **What is timed.** From files on disk to the answer as a pandas DataFrame: read + compute +
  materialise. Library imports and Spark's JVM start are recorded separately (`startup_s`)
  and excluded.
- **Isolation.** One fresh process per measurement. Peak memory is the highest resident
  memory of that process tree (including Spark's JVM), sampled every 10 ms. It includes the
  interpreter and imported libraries (about 130 MB for pandas + pyarrow).
- **Failure is a result.** A run above 80 % of RAM is killed and recorded as `oom`; one
  above the timeout as `timeout`; larger scales are then skipped for that configuration.
- **Repeats.** Median of `repeats` runs. The OS page cache is warm after the first run, so
  numbers describe repeated analysis, not a cold first read.
- **Fair defaults.** Each engine is used idiomatically (Pandas reads only the needed columns,
  Polars uses lazy scans, DuckDB queries files in place, Spark gets a local-mode shuffle
  partition count). The naive alternatives are measured separately as optimisation variants.
- **Correctness first.** `scalebench.check` compares every engine, layout and variant against
  a reference answer before anything is timed.
- **Nested subsets.** A subset is `sample_key < threshold`, where `sample_key` is a hash of
  the row identity, so the 1M subset contains the 300k subset and sizes are approximate.
- **Cleaning.** Line breaks inside review text are replaced by spaces so CSV holds one record
  per line; `images` is reduced to a count; duplicates on (user, item, timestamp) are dropped.

## The real run (Movies_and_TV, November 2026)

Machine: Intel i5-13400F (16 threads), 31 GB RAM of which 24 GB given to WSL2, data on an external
USB SSD. 17,158,550 reviews after cleaning (8.4 GB raw JSON). Results in `results/`, figures in
`figures/`. What happened on the way, all of it worth a sentence in the report:

- **Download:** the original UCSD links return 404; the data now comes from Hugging Face.
- **For large runs set `swap=0` in `.wslconfig`.** With swap, a process that outgrows memory
  makes the whole VM crawl (see Spark below); without it, the kernel kills that one process and
  the benchmark records it as `oom`.
- **WSL2 crashed twice** while writing the subsets: its swap file and Windows' page file lived on
  a nearly full C: drive. Fixed by `swapFile=E:\\WSL\\swap.vhdx` in `.wslconfig` and moving the
  Windows page file to D:. A crash mid-write left a truncated Parquet file ("no magic bytes"),
  so ingest was re-run.
- **Correctness check:** pandas and Dask disagreed with the other engines on Q5 over CSV because
  pandas reads review texts like "NA" or "null" as missing. Fixed with `keep_default_na=False`.
- **Engines:** all 1,434 runs completed; at 17M rows every engine fits in 24 GB (pandas peaks at
  9.6 GB on Q5).
- **ML:** in-memory scikit-learn exceeded the memory cap on the full 15.7M training reviews
  (19.3 GB); streamed SGD trained on all of it in 2 GB with the same AUC. The cached Spark sweep
  ran out of JVM heap at 9.3M (the cache competes with training for memory).
- **Spark on the full data froze the whole VM** (swapping); the 1-hour timeout could not fire
  because the monitor itself was starved. Killed after ~9 h and recorded as `timeout`.
- **Spark convergence:** every Spark fit used all 100 iterations. At 1M reviews: 100 iterations
  AUC 0.966, 300 iterations 0.976, Spark's default standardisation 0.925; scikit-learn 0.986 in 72.
  Spark's AUC falls with data size because the iteration budget is fixed. Reported as a finding;
  `results/ml_spark_maxiter100.jsonl` keeps the original Spark records.

## Known limits

- PySpark currently warns that pandas 3 is not fully supported; it works for these queries,
  but pinning `pandas<3` is the safe choice if anything breaks.
- In stage 1 Spark runs in local mode. That measures its overhead on one machine, not a cluster;
  stage 2 (`cluster/`) runs it on a real cluster.
- Spark's peak memory mostly reflects its configured heap (40 % of RAM by default): the JVM
  grows towards that limit whether or not it needs the memory. Say so when comparing memory.
- Headless Chrome usually renders WebGL in software; `results/viz.jsonl` records the renderer.
- PyDeck is left out: it draws maps and this dataset has no geographic fields.

## Layout

```
config.toml          category, scales, repeats, limits
scalebench/
  data/              download, synth, ingest (clean), subsets (layouts)
  engines/           one module per engine, same six queries
  queries.py         workload definition          suites.py   what is measured
  worker.py          one measurement              bench.py    orchestration, time + memory
  check.py           cross-engine correctness     analyze.py  figures and tables
  eda.py             exploratory data figures     pipeline.py runs every step in order
  viz/               aggregate (cube, latency), dashboards, viz_bench
  ml/                prepare (splits), trainers, worker, bench
results/             runs.jsonl, latency.json, viz.jsonl, environment.json, tables/, summary.md
figures/             report figures (pdf + png), dashboards/
```

---

# Stage 2: cluster and cloud database (`cluster/`)

How to run it on UCloud: [`cluster/UCLOUD.md`](cluster/UCLOUD.md).

| Module | What it does |
|---|---|
| `ingest.py` | Spark: raw JSON -> cleaned, de-duplicated Parquet; nested subsets by a hash of (user, item, timestamp) |
| `bench.py` | Spark suites `queries` (Q1-Q6), `join` (Q6 with broadcast / sort-merge / AQE, Q7 large-large join), `ml` (logistic regression), `kmeans` (user segments, k by silhouette) |
| `single.py` | DuckDB and Polars on one node of the same machine type, one fresh process per query |
| `pg_bench.py` | loads the subsets into PostgreSQL with `COPY`, runs Q1-Q6 without and with indexes |
| `analyze.py` | figures in `figures/cluster/` and `results/cluster/summary.md` |
| `ucloud_job.sh`, `job.env`, `init.sh`, `resources.py`, `download.sh` | job script, settings, dependency install, cgroup-based resource detection, download |

Results: `results/cluster/cluster.jsonl` (838 Spark and single-node measurements),
`results/cluster/postgres.jsonl`, and the raw job logs in `results/cluster/logs/`.

Repository layout:

```
report/              report.pdf, main.tex, refs.bib, figures/
scalebench/          stage 1 code            cluster/        stage 2 code
results/             stage 1 results         results/cluster/  stage 2 results and logs
figures/             stage 1 figures         figures/cluster/  stage 2 figures
```

The data itself is not in the repository; `scalebench.data.download` and `cluster/download.sh`
fetch it.

## Use of AI

Claude (Anthropic; Claude Opus 5.5) was used for the following:

- **Code:** implemented the code in this repository for the experiments I specified; I ran, tested and debugged it on my own computer and on UCloud.
- **Planning and setup:** helped plan the experiments, guided the UCloud setup and diagnosed failures during the runs.
- **Results:** computed the statistics and produced the figures and tables from the raw measurement files.
- **References:** suggested related work and placed the citations, each of which I read and checked against the claim it supports.
- **Writing:** drafted the structure and text of the report, which I reviewed and corrected.

I chose the project and the data set, ran all experiments on my own computer and on UCloud, checked and interpreted the results, and am responsible for the content of the report.
