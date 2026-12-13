"""Run the whole project, or part of it, in order. Works the same on Windows, macOS and Linux.

    python -m scalebench.pipeline                  # everything, real data
    python -m scalebench.pipeline --synth          # 3M synthetic rows instead of the download
    python -m scalebench.pipeline --from bench     # resume at a step
    python -m scalebench.pipeline --only ml_bench analyze
    python -m scalebench.pipeline --list

Every step is safe to re-run; the two benchmark steps resume where they stopped.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import time

from . import config

STEPS = [
    ("download", "scalebench.data.download", "raw files from the McAuley Lab repository"),
    ("ingest", "scalebench.data.ingest", "raw JSON -> cleaned Parquet"),
    ("subsets", "scalebench.data.subsets", "nested subsets x storage layouts"),
    ("eda", "scalebench.eda", "exploratory figures of the data"),
    ("check", "scalebench.check", "all engines must agree before anything is timed"),
    ("bench", "scalebench.bench", "engines / storage / optimisation suites"),
    ("aggregate", "scalebench.viz.aggregate", "pre-aggregated cube + dashboard query latency"),
    ("dashboards", "scalebench.viz.dashboards", "the three interactive dashboards"),
    ("viz_bench", "scalebench.viz.viz_bench", "render scaling of the plotting libraries"),
    ("ml_prepare", "scalebench.ml.prepare", "sentiment training sets per scale + fixed test set"),
    ("ml_tune", "scalebench.ml.tune", "choose lambda on the validation set"),
    ("ml_convergence", "scalebench.ml.convergence", "Spark iterations vs AUC against scikit-learn"),
    ("ml_bench", "scalebench.ml.bench", "ML training at every scale, caching experiment"),
    ("analyze", "scalebench.analyze", "figures/ and results/tables/"),
]


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--synth", action="store_true", help="generate 3M synthetic rows instead of downloading")
    ap.add_argument("--from", dest="start", choices=[s[0] for s in STEPS])
    ap.add_argument("--only", nargs="*", choices=[s[0] for s in STEPS])
    ap.add_argument("--list", action="store_true")
    args = ap.parse_args()
    if args.list:
        for name, _, what in STEPS:
            print(f"{name:<11} {what}")
        return

    names = [s[0] for s in STEPS]
    selected = args.only or (names[names.index(args.start):] if args.start else names)
    cfg = config.load()
    for name, module, what in STEPS:
        if name not in selected:
            continue
        cmd = [sys.executable, "-m", module]
        if name == "download" and args.synth:
            cmd = [sys.executable, "-m", "scalebench.data.synth", "--rows", "3000000"]
        if name == "ingest" and args.synth:
            cmd += ["--categories", "Synthetic"]
        print(f"\n=== {name}: {what}", flush=True)
        t0 = time.perf_counter()
        code = subprocess.call(cmd, cwd=config.ROOT)
        print(f"=== {name} finished in {(time.perf_counter() - t0) / 60:.1f} min (exit {code})", flush=True)
        if code != 0:
            sys.exit(f"step '{name}' failed - fix it, then resume with: python -m scalebench.pipeline --from {name}")
    print(f"\ndone. figures: {cfg.figures_dir}  tables: {cfg.results_dir / 'tables'}")


if __name__ == "__main__":
    main()
