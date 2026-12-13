"""Benchmark orchestrator: runs the suites over every data scale and records time and memory.

    python -m scalebench.bench                       # all suites, all scales
    python -m scalebench.bench --suite engines       # one suite
    python -m scalebench.bench --max-rows 1000000    # only the small scales (quick look)
    python -m scalebench.bench --fresh               # forget earlier results first

Every measurement is a fresh `scalebench.worker` process. While it runs, this process samples
the resident memory of the worker and all its children (Spark's JVM is a child) every 10 ms
and keeps the peak. A run is stopped and recorded as
    "oom"      if the process tree exceeds mem_cap_frac of physical RAM (or the engine itself
               reports out-of-memory),
    "timeout"  if it exceeds timeout_s.
Once a configuration has failed at one scale it is not attempted at larger ones ("skipped").
Results are appended to results/runs.jsonl after every run, so the benchmark can be
interrupted and resumed; finished runs are never repeated.
"""
from __future__ import annotations

import argparse
import json
import os
import platform
import subprocess
import sys
import tempfile
import time
from importlib import metadata
from pathlib import Path

import psutil

from . import config, suites

OOM_MARKERS = ("OutOfMemoryError", "MemoryError", "Out of Memory", "out of memory", "Cannot allocate memory",
               "std::bad_alloc", "ArrowMemoryError")
OVER_CAP_GRACE_S = 0.5
KEY = ("engine", "variant", "fmt", "query", "threads", "scale", "rep")


def environment() -> dict:
    libs = {}
    for name in ("pandas", "polars", "duckdb", "dask", "pyspark", "pyarrow", "plotly", "bokeh", "holoviews", "datashader"):
        try:
            libs[name] = metadata.version(name)
        except metadata.PackageNotFoundError:
            libs[name] = None
    cpu = platform.processor() or platform.machine()
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                cpu = line.split(":", 1)[1].strip()
                break
    except OSError:
        pass
    return {"cpu": cpu, "logical_cores": os.cpu_count(), "physical_cores": psutil.cpu_count(logical=False),
            "ram_gb": round(psutil.virtual_memory().total / 2**30, 1), "os": platform.platform(),
            "python": platform.python_version(), "libraries": libs}


def _tree_rss(proc: psutil.Process) -> tuple[int, dict]:
    """Resident memory of the process and all its descendants, plus a per-process breakdown."""
    total, parts = 0, {}
    try:
        for p in [proc, *proc.children(recursive=True)]:
            try:
                rss = p.memory_info().rss
                total += rss
                name = p.name()
                parts[name] = parts.get(name, 0) + rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
    except psutil.NoSuchProcess:
        pass
    return total, parts


def _kill_tree(proc: psutil.Process) -> None:
    try:
        for p in proc.children(recursive=True):
            p.kill()
        proc.kill()
    except psutil.NoSuchProcess:
        pass


def measure(cmd: list[str], timeout_s: float, mem_cap: int) -> dict:
    with tempfile.TemporaryFile("w+") as out, tempfile.TemporaryFile("w+") as err:
        t0 = time.perf_counter()
        proc = psutil.Popen(cmd, stdout=out, stderr=err, cwd=config.ROOT)
        peak, peak_parts, status, over_since, prev = 0, {}, None, None, 0
        while proc.poll() is None:
            rss, parts = _tree_rss(proc)
            held = min(rss, prev)  # peak = highest level seen on two consecutive samples
            prev = rss
            if held > peak:
                peak, peak_parts = held, parts
            # Only memory that STAYS above the cap counts: single samples can spike while
            # processes start or exit (seen once with Spark), and one bad sample must not end a series.
            if rss > mem_cap:
                over_since = over_since or time.perf_counter()
                if time.perf_counter() - over_since >= OVER_CAP_GRACE_S:
                    status = "oom"
            else:
                over_since = None
            if not status and time.perf_counter() - t0 > timeout_s:
                status = "timeout"
            if status:
                _kill_tree(proc)
                proc.wait()
                break
            time.sleep(0.01)
        wall = time.perf_counter() - t0
        out.seek(0)
        err.seek(0)
        stdout, stderr = out.read(), err.read()

    rec = {"wall_s": round(wall, 4), "peak_rss_mb": round(peak / 2**20, 1),
           "peak_by_process_mb": {k: round(v / 2**20) for k, v in sorted(peak_parts.items(), key=lambda kv: -kv[1])}}
    if status is None:
        line = next((ln for ln in reversed(stdout.splitlines()) if ln.startswith("RESULT ")), None)
        if proc.returncode == 0 and line:
            status = "ok"
            rec.update(json.loads(line[len("RESULT "):]))
        elif proc.returncode in (-9, 137) or any(m in stderr for m in OOM_MARKERS):
            status = "oom"
        else:
            status = "error"
            tail = [ln for ln in stderr.strip().splitlines() if ln.strip()]
            rec["error"] = tail[-1][:300] if tail else f"exit code {proc.returncode}"
    rec["status"] = status
    return rec


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--suite", nargs="*", default=suites.SUITES, choices=suites.SUITES)
    ap.add_argument("--engines", nargs="*", help="default: config.toml")
    ap.add_argument("--repeats", type=int)
    ap.add_argument("--max-rows", type=int, help="ignore scales larger than this")
    ap.add_argument("--fresh", action="store_true", help="delete results/runs.jsonl first")
    args = ap.parse_args()

    cfg = config.load()
    engines = args.engines or cfg.engines
    repeats = args.repeats or cfg.repeats
    manifest = json.loads(cfg.manifest_path.read_text())
    scales = [s for s in manifest["scales"] if not args.max_rows or s["rows"] <= args.max_rows]
    if not scales:
        sys.exit("no scales selected")
    largest = scales[-1]["label"]

    cfg.results_dir.mkdir(exist_ok=True)
    runs_path = cfg.results_dir / "runs.jsonl"
    if args.fresh and runs_path.exists():
        runs_path.unlink()
    env = environment()
    (cfg.results_dir / "environment.json").write_text(json.dumps(env, indent=2))
    mem_cap = int(psutil.virtual_memory().total * cfg.mem_cap_frac)

    done, failed = set(), {}
    if runs_path.exists():
        for line in runs_path.read_text().splitlines():
            r = json.loads(line)
            done.add(tuple(r[k] for k in KEY))
            if r["status"] in ("oom", "timeout"):
                failed[tuple(r[k] for k in KEY[:5])] = r["status"]

    grid, seen = [], set()
    for suite in args.suite:
        for run in suites.runs(suite, engines):
            ident = tuple(run[k] for k in KEY[:5])
            if ident not in seen:
                seen.add(ident)
                grid.append(run)
    plan = [(s, run, rep) for s in scales for run in grid
            if run["scales"] == "all" or s["label"] == largest
            for rep in range(repeats)]
    todo = [(s, run, rep) for s, run, rep in plan
            if (*(run[k] for k in KEY[:5]), s["label"], rep) not in done]
    print(f"{env['cpu']} | {env['logical_cores']} cores | {env['ram_gb']} GB RAM | memory cap {mem_cap / 2**30:.1f} GB")
    print(f"{len(todo)} runs to do ({len(plan) - len(todo)} already recorded)")

    with open(runs_path, "a") as sink:
        for i, (scale, run, rep) in enumerate(todo, 1):
            ident = tuple(run[k] for k in KEY[:5])
            base = {k: run[k] for k in ("engine", "variant", "fmt", "query", "threads")}
            base.update(scale=scale["label"], rows=scale["rows"], rep=rep)
            if ident in failed:
                rec = {**base, "status": f"skipped_{failed[ident]}"}
            else:
                cmd = [sys.executable, "-m", "scalebench.worker", "--engine", run["engine"], "--query", run["query"],
                       "--fmt", run["fmt"], "--scale-dir", str(cfg.subsets_dir / scale["label"]),
                       "--variant", run["variant"], "--threads", str(run["threads"])]
                rec = {**base, **measure(cmd, cfg.timeout_s, mem_cap)}
                if rec["status"] in ("oom", "timeout"):
                    failed[ident] = rec["status"]
            sink.write(json.dumps(rec) + "\n")
            sink.flush()
            shown = f"{rec.get('elapsed_s', float('nan')):8.3f}s {rec.get('peak_rss_mb', 0):8.0f} MB" if rec["status"] == "ok" else rec["status"]
            threads = f" t={run['threads']}" if run["threads"] else ""
            print(f"[{i}/{len(todo)}] {scale['label']:>10} {run['engine']:<7} {run['variant']:<9} {run['fmt']:<14} {run['query']}{threads} #{rep}  {shown}", flush=True)


if __name__ == "__main__":
    main()
