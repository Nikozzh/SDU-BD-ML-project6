# Running the cluster and cloud-database experiments on UCloud

This is the procedure that produced the results in `results/cluster/` (December 2026,
DeiC Interactive HPC SDU/K8s, app **Spark Cluster 4.3.0**). The original plan of running
everything as batch jobs did not work for multi-node clusters (see *Pitfalls*), so the
benchmarks were started by hand from a terminal on node 1.

Settings live in `cluster/job.env`; every `KEY=VALUE` given on the command line overrides it.

## Job form (same for every Spark job)

| field | value |
|---|---|
| Version | 4.3.0 |
| Machine type | `cpu-amd-zen5-16-vcpu` (16 vCPU, 48 GB RAM, about 44 GB usable) |
| Folder #1 | `p6` (appears as `/work/p6`) |
| Initialization | `p6/abdml-project6-cluster/code/cluster/init.sh` |
| Cache installed dependencies | **off** (with it on, the folder was not mounted) |
| Batch processing | empty (interactive job) |

## 0. Setup (once)
Files → My workspace → create folder `p6` → upload the code zip → right-click → Extract.
Check that `p6/abdml-project6-cluster/code/cluster/ucloud_job.sh` exists.

## 1. Download and ingest
One 4-node job. In the node 1 terminal:

```bash
ls /work/p6                     # the folder must be there, or every step fails silently
bash /work/p6/abdml-project6-cluster/code/cluster/ucloud_job.sh STEPS=download,ingest
```

Downloads Home_and_Kitchen and Clothing_Shoes_and_Jewelry (about 89 GB of JSON), cleans them in
Spark (37 s + 15 s on 4 nodes) and writes nested subsets of 1, 3, 10, 33, 66 and 132 million
reviews to `/work/p6/data/scales/`.

## 2. Benchmarks, one job per cluster size
Start a job with 4, 2 and 1 nodes. In the node 1 terminal, wait until init has finished
(`python3 -c "import duckdb, psycopg"` works), then:

```bash
cd /work/p6/abdml-project6-cluster/code/cluster
nohup bash ucloud_job.sh STEPS=bench > /work/p6/logs/bench4.out 2>&1; sleep 60; kill -9 -1 &
tail -f /work/p6/logs/bench4.out
```

The 1-node job uses `STEPS=single,bench`: it also runs DuckDB and Polars on the same node.
The final `kill -9 -1` ends the job when the run is done, so it stops using core-hours. UCloud
then reports "failed, exit code 137", which is expected.

The logged runs took 17 min (4 nodes), 21 min (2 nodes) and 47 min (1 node, including the
single-node engines); give each job a few hours anyway, since the auto-stop ends it early.

## 3. Cloud database (PostgreSQL)
1. Apps → **PostgreSQL Server**, same machine type. Network #1: create a private network
   (e.g. `p6net`) and give the job a hostname (e.g. `p6-postgres`). Note user, password, database.
2. A 1-node Spark Cluster job attached to the same network. In its terminal:

```bash
cd /work/p6/abdml-project6-cluster/code
export P6_ROOT=/work/p6 PYTHONPATH=$PWD PGHOST=p6-postgres PGUSER=... PGPASSWORD=... PGDATABASE=...
nohup python3 -m cluster.pg_bench --scales 1e6,3e6,10e6,33e6 --repeats 3 > /work/p6/logs/pg.out 2>&1; sleep 60; kill -9 -1 &
```

3. Stop the PostgreSQL job afterwards (it keeps using core-hours otherwise).

## 4. Analyse
Copy `p6/results/` home and run

```bash
python -m cluster.analyze --results results/cluster --out figures/cluster
```

## Pitfalls found on the way
* **Containers report the host, not the job.** `nproc` and `free` show the physical server
  (248 cores, 755 GB). Executor sizes are derived from the container's cgroup limits
  (`resources.py`) instead.
* **Multi-node batch jobs end after about a minute**, once the worker nodes' start-up scripts
  finish. Interactive jobs with `nohup` and the `kill -9 -1` auto-stop work.
* **Cached dependencies** left Folder #1 unmounted; keep the option off.
* **Spark's REST API forgets old stages** by default, which made shuffle-byte deltas negative;
  `spark.ui.retainedStages` is raised in `common.py`.
* **PostgreSQL rejects NUL bytes** in text; `pg_bench.py` strips them before `COPY`.
