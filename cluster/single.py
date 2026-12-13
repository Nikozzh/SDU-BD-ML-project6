"""Single-node baseline on ONE cluster machine: DuckDB and Polars on the same data and hardware.

    python -m cluster.single --engines duckdb,polars --scales all

This is the fair version of "Spark vs single-node engines": same machine type, same files,
same disk. Every run is a fresh process measured by scalebench.bench.measure (wall time, peak
memory, out-of-memory and timeout handling), exactly as in the local benchmark.
Also runs Q7 (the large-large join from cluster.bench) for both engines.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time

from cluster import common

Q7_DUCKDB = """
    WITH r AS (SELECT user_id, year, rating FROM {src}),
         u AS (SELECT user_id, avg(rating) AS user_mean, count(*) AS user_n FROM r GROUP BY user_id)
    SELECT r.year, count(*) AS n, avg(r.rating - u.user_mean) AS mean_rel_rating
    FROM r JOIN u USING (user_id) WHERE u.user_n >= 2 GROUP BY r.year ORDER BY r.year"""


def q7_worker(engine: str, scale_dir: str) -> None:
    path = os.path.join(scale_dir, "reviews.parquet")
    t0 = time.perf_counter()
    threads = int(os.environ.get("JOB_CORES", "0"))
    if engine == "duckdb":
        import duckdb
        con = duckdb.connect()
        if threads:
            con.execute(f"SET threads = {threads}")
        df = con.execute(Q7_DUCKDB.format(src=f"read_parquet('{path}/*.parquet')")).df()
    else:
        if threads:
            os.environ["POLARS_MAX_THREADS"] = str(threads)
        import polars as pl
        lf = pl.scan_parquet(f"{path}/*.parquet").select("user_id", "year", "rating")
        users = lf.group_by("user_id").agg(user_mean=pl.col("rating").mean(), user_n=pl.len())
        df = (lf.join(users, on="user_id").filter(pl.col("user_n") >= 2)
                .group_by("year").agg(n=pl.len(), mean_rel_rating=(pl.col("rating") - pl.col("user_mean")).mean())
                .sort("year").collect().to_pandas())
    print("RESULT " + json.dumps({"elapsed_s": round(time.perf_counter() - t0, 4), "rows_out": len(df)}))


def main() -> None:
    if len(sys.argv) > 1 and sys.argv[1] == "--q7-worker":
        return q7_worker(sys.argv[2], sys.argv[3])
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--engines", default="duckdb,polars")
    ap.add_argument("--scales", default="all")
    ap.add_argument("--queries", default="q1,q2,q3,q4,q5,q6,q7")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--timeout", type=float, default=1800)
    ap.add_argument("--mem-cap-frac", type=float, default=0.85)
    args = ap.parse_args()

    from scalebench.bench import measure

    from cluster import resources
    cores, mem = resources.cores(), resources.memory_bytes()   # the job's limits, not the host's
    mem_cap = int(mem * args.mem_cap_frac)
    machine = {"cores": cores, "ram_gb": round(mem / 2**30, 1)}
    common.log({"suite": "single_machine", **machine})
    failed = set()
    for rows, d in common.pick_scales(args.scales):
        for engine in args.engines.split(","):
            for q in args.queries.split(","):
                if (engine, q) in failed:
                    continue
                if q == "q7":
                    cmd = [sys.executable, "-m", "cluster.single", "--q7-worker", engine, str(d)]
                else:
                    cmd = [sys.executable, "-m", "scalebench.worker", "--engine", engine, "--query", q,
                           "--fmt", "parquet", "--scale-dir", str(d), "--threads", str(cores)]
                times = []
                for rep in range(args.repeats):
                    rec = measure(cmd, args.timeout, mem_cap)
                    out = {"suite": "single", "engine": engine, "query": q, "rows": rows, "rep": rep,
                           "nodes": 1, "total_cores": machine["cores"], "status": rec["status"],
                           "seconds": rec.get("seconds", rec.get("elapsed_s", rec["wall_s"])), "wall_s": rec["wall_s"],
                           "peak_rss_mb": rec["peak_rss_mb"]}
                    if "error" in rec:
                        out["error"] = rec["error"]
                    common.log(out)
                    if rec["status"] != "ok":
                        failed.add((engine, q))
                        break
                    times.append(out["seconds"])
                if times:
                    print(f"  {engine:7s} {q} n={rows:>12,}  median {statistics.median(times):.2f}s", flush=True)


if __name__ == "__main__":
    main()
