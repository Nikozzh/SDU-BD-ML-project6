"""Shared helpers for the UCloud cluster experiments.

Layout under P6_ROOT (default /work/p6, the folder mounted into every UCloud job):

    P6_ROOT/code/               this repository
    P6_ROOT/raw/                downloaded JSON lines (cluster/download.sh)
    P6_ROOT/data/meta.parquet   cleaned product metadata (Spark dataset = directory of part files)
    P6_ROOT/data/scales/n<rows>/reviews.parquet   nested subsets; the largest one is the full data
    P6_ROOT/data/scales/n<rows>/meta.parquet      -> symlink to ../../meta.parquet
    P6_ROOT/results/cluster.jsonl                 one JSON record per measurement (appended)
"""
from __future__ import annotations

import json
import os
import socket
import threading
import time
import urllib.request

_HTTP = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # cluster-internal: never via a proxy
from contextlib import contextmanager
from pathlib import Path

ROOT = Path(os.environ.get("P6_ROOT", "/work/p6"))
RAW = ROOT / "raw"
DATA = ROOT / "data"
SCALES = DATA / "scales"
RESULTS = Path(os.environ.get("P6_RESULTS", ROOT / "results"))


def scale_dirs() -> list[tuple[int, Path]]:
    """(rows, dir) for every subset, smallest first."""
    out = []
    for d in SCALES.glob("n*"):
        if (d / "reviews.parquet").exists():
            out.append((int(d.name[1:]), d))
    return sorted(out)


def pick_scales(spec: str) -> list[tuple[int, Path]]:
    """'all', 'max' or a comma- or space-separated list of row counts (nearest existing subset)."""
    have = scale_dirs()
    if not have:
        raise SystemExit(f"no subsets under {SCALES} - run cluster.ingest first")
    if spec == "all":
        return have
    if spec == "max":
        return have[-1:]
    wanted = [int(float(x)) for x in spec.replace(",", " ").split()]
    return sorted({min(have, key=lambda h: abs(h[0] - w)) for w in wanted})


def log(record: dict, name: str = "cluster.jsonl") -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)
    record = {"t": time.strftime("%Y-%m-%dT%H:%M:%S"), "host": socket.gethostname(),
              "machine": os.environ.get("MACHINE", ""), **record}
    with open(RESULTS / name, "a") as f:
        f.write(json.dumps(record) + "\n")
    print(json.dumps(record), flush=True)


# ------------------------------------------------------------------ Spark
def spark_session(app: str):
    """Session for spark-submit against the standalone master (or local[*] when run directly)."""
    from pyspark.sql import SparkSession

    b = SparkSession.builder.appName(app)
    if "SPARK_MASTER" in os.environ:
        b = b.master(os.environ["SPARK_MASTER"])
    spark = (b.config("spark.sql.session.timeZone", "UTC")
              .config("spark.ui.showConsoleProgress", "false")
              .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def wait_for_executors(spark, expected_nodes: int, timeout_s: float = 180) -> None:
    """Standalone executors register a few seconds after the app starts; do not time anything before."""
    t0 = time.time()
    while time.time() - t0 < timeout_s:
        if n_executors(spark) >= expected_nodes:
            return
        time.sleep(2)
    print(f"WARNING: only {n_executors(spark)} of {expected_nodes} executors after {timeout_s}s", flush=True)


def _executor_infos(spark):
    return list(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos())  # includes the driver


def n_executors(spark) -> int:
    return max(0, len(_executor_infos(spark)) - 1)


def executor_hosts(spark) -> set[str]:
    """Hosts that run an executor. Standalone starts one executor per worker, and node1 runs a worker."""
    return {e.host() for e in _executor_infos(spark)}


def _master_workers(master: str) -> int:
    host = master.replace("spark://", "").split(":")[0]
    try:
        with _HTTP.open(f"http://{host}:8080/json/", timeout=5) as r:
            return int(json.load(r).get("aliveworkers", 0))
    except Exception:
        return 0


def cluster_info(spark) -> dict:
    sc = spark.sparkContext
    conf = sc.getConf()
    cores = sc.defaultParallelism
    info = {"spark_version": spark.version, "master": sc.master, "total_cores": cores,
            "nodes": (_master_workers(sc.master) or len(executor_hosts(spark))) if sc.master.startswith("spark://") else 1,
            "executors": n_executors(spark),
            "executor_memory": conf.get("spark.executor.memory", "1g"),
            "driver_memory": conf.get("spark.driver.memory", "1g")}
    if sc.master.startswith("spark://"):
        info["master_workers"] = _master_workers(sc.master)
    return info


@contextmanager
def time_limit(spark, seconds: float):
    """Cancel all running Spark jobs when the block takes longer than `seconds`."""
    fired = threading.Event()

    def cancel():
        fired.set()
        spark.sparkContext.cancelAllJobs()

    timer = threading.Timer(seconds, cancel)
    timer.start()
    try:
        yield fired
    finally:
        timer.cancel()


class StageMeter:
    """Bytes read and shuffled by the jobs of one measurement, from Spark's monitoring REST API.

    Best effort: returns {} when the UI is not reachable."""

    def __init__(self, spark):
        self.sc = spark.sparkContext
        self.base = (self.sc.uiWebUrl or "").rstrip("/")

    def _totals(self) -> dict:
        if not self.base:
            return {}
        url = f"{self.base}/api/v1/applications/{self.sc.applicationId}/stages?status=complete"
        try:
            with _HTTP.open(url, timeout=10) as r:
                stages = json.load(r)
        except Exception:
            return {}
        keys = ("inputBytes", "shuffleReadBytes", "shuffleWriteBytes", "memoryBytesSpilled", "diskBytesSpilled")
        return {k: sum(int(s.get(k, 0) or 0) for s in stages) for k in keys} | {"stages": len(stages)}

    def __enter__(self):
        self.before = self._totals()
        return self

    def __exit__(self, *exc):
        time.sleep(0.5)  # the listener updates the store asynchronously
        after = self._totals()
        self.delta = {k: after[k] - self.before.get(k, 0) for k in after} if after and self.before else {}
        return False
