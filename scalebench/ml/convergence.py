"""How many iterations does Spark's optimiser need? (the convergence finding, measured properly)

    python -m scalebench.ml.convergence

On the training set closest to `tune_rows` (default 1M reviews), with the tuned lambda:
  * scikit-learn L-BFGS, run to convergence once (reference AUC and iteration count);
  * Spark LogisticRegression with maxIter in `convergence_iters`, both with standardisation
    off (same objective as scikit-learn) and on (Spark's default).
Each Spark fit runs in its own worker process (scalebench.ml.worker semantics: fresh JVM,
measured time). Writes results/ml_convergence.json; analyze draws figures/ml_convergence.
"""
from __future__ import annotations

import argparse
import json
import sys

import psutil

from .. import config
from ..bench import measure


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.parse_args()
    cfg = config.load()
    ml_root = cfg.data_root / "ml"
    manifest = json.loads((ml_root / "manifest.json").read_text())
    target = int(cfg.ml.get("tune_rows", 1_000_000))
    scale = min(manifest["scales"], key=lambda s: abs(s["rows"] - target))
    iters = [int(i) for i in cfg.ml.get("convergence_iters", [25, 50, 100, 200, 400])]
    mem_cap = int(psutil.virtual_memory().total * cfg.mem_cap_frac)
    timeout = float(cfg.ml.get("timeout_s", 3600))

    def run(trainer, extra):
        cmd = [sys.executable, "-m", "scalebench.ml.worker", "--trainer", trainer, "--scale", scale["label"]] + extra
        return measure(cmd, timeout, mem_cap)

    records = []
    ref = run("sklearn", [])
    records.append({"trainer": "sklearn", "max_iter": None, "standardization": False, **ref})
    print(f"scikit-learn: AUC {ref.get('auc')}  iterations {ref.get('info', {}).get('n_iter')}")
    for std in (False, True):
        for n in iters:
            rec = run("spark", ["--max-iter", str(n)] + (["--standardization"] if std else []))
            records.append({"trainer": "spark", "max_iter": n, "standardization": std, **rec})
            shown = f"AUC {rec['auc']:.4f}  {rec['train_s']:.0f}s  used {rec['info']['n_iter']}" if rec["status"] == "ok" else rec["status"]
            print(f"spark standardization={std!s:<5} maxIter={n:<4} {shown}", flush=True)
    out = {"scale": scale["label"], "rows": scale["rows"], "runs": records}
    (cfg.results_dir / "ml_convergence.json").write_text(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
