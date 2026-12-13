"""ML scaling experiment: every trainer at every training-set size.

    python -m scalebench.ml.bench                    # trainers and repeats from config.toml [ml]
    python -m scalebench.ml.bench --max-rows 1000000 --trainers sklearn spark
    python -m scalebench.ml.bench --fresh

Each (trainer, scale, repeat) is a fresh scalebench.ml.worker process, measured with the same
code as the engine benchmark (scalebench.bench.measure): wall time, peak memory of the process
tree, oom / timeout. A trainer that fails at one scale is skipped at larger ones. Results are
appended to results/ml.jsonl as they finish, so an interrupted run resumes.

What comes out:
    * training time and peak memory vs data size       (does the method scale?)
    * test AUC vs data size                            (does more data still help? learning curve)
    * spark_grid_nocache vs spark_grid_cache           (what caching buys an iterative workload)
"""
from __future__ import annotations

import argparse
import json
import sys

import psutil

from .. import config
from ..bench import environment, measure


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--trainers", nargs="*", help="default: config.toml [ml] trainers")
    ap.add_argument("--repeats", type=int)
    ap.add_argument("--max-rows", type=int, help="ignore training sets larger than this")
    ap.add_argument("--fresh", action="store_true", help="delete results/ml.jsonl first")
    args = ap.parse_args()

    cfg = config.load()
    trainers = args.trainers or cfg.ml["trainers"]
    repeats = args.repeats or int(cfg.ml.get("repeats", 1))
    manifest = json.loads((cfg.data_root / "ml" / "manifest.json").read_text())
    scales = [s for s in manifest["scales"] if not args.max_rows or s["rows"] <= args.max_rows]
    timeout_s = float(cfg.ml.get("timeout_s", 3600))
    mem_cap = int(psutil.virtual_memory().total * cfg.mem_cap_frac)

    cfg.results_dir.mkdir(exist_ok=True)
    path = cfg.results_dir / "ml.jsonl"
    if args.fresh and path.exists():
        path.unlink()
    (cfg.results_dir / "environment.json").write_text(json.dumps(environment(), indent=2))
    done, failed = set(), {}
    if path.exists():
        for line in path.read_text().splitlines():
            r = json.loads(line)
            done.add((r["trainer"], r["scale"], r["rep"]))
            if r["status"] in ("oom", "timeout"):
                failed[r["trainer"]] = r["status"]

    small_reps = int(cfg.ml.get("repeats_small", repeats))
    small_max = int(cfg.ml.get("repeats_small_max_rows", 0))

    def reps_for(scale):  # small training sets are cheap: repeat them to show the run-to-run spread
        return args.repeats or (max(repeats, small_reps) if scale["rows"] <= small_max else repeats)

    todo = [(s, t, rep) for s in scales for t in trainers for rep in range(reps_for(s)) if (t, s["label"], rep) not in done]
    print(f"{len(todo)} training runs to do; test set {manifest['test']['rows']:,} rows; "
          f"timeout {timeout_s:.0f}s, memory cap {mem_cap / 2**30:.1f} GB")
    with open(path, "a") as sink:
        for i, (scale, trainer, rep) in enumerate(todo, 1):
            base = {"trainer": trainer, "scale": scale["label"], "rows": scale["rows"], "rep": rep}
            if trainer in failed:
                rec = {**base, "status": f"skipped_{failed[trainer]}"}
            else:
                cmd = [sys.executable, "-m", "scalebench.ml.worker", "--trainer", trainer, "--scale", scale["label"]]
                rec = {**base, **measure(cmd, timeout_s, mem_cap)}
                if rec["status"] in ("oom", "timeout"):
                    failed[trainer] = rec["status"]
            sink.write(json.dumps(rec) + "\n")
            sink.flush()
            shown = (f"{rec['train_s']:8.1f}s {rec['peak_rss_mb']:7.0f} MB  AUC {rec['auc']:.4f}"
                     if rec["status"] == "ok" else rec["status"])
            print(f"[{i}/{len(todo)}] {scale['label']:>10} {trainer:<19} #{rep}  {shown}", flush=True)


if __name__ == "__main__":
    main()
