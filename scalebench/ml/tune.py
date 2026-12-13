"""Choose the regularisation strength lambda on the validation set (never on the test set).

    python -m scalebench.ml.tune

Trains the in-memory scikit-learn model on the training set closest to `tune_rows` (default
1M reviews) once per value in [ml] grid, scores each on data/ml/valid.parquet, and writes the
winner to results/ml_tuning.json. Every trainer then uses that lambda (scalebench.ml.worker
reads the file), so the scaling experiment runs with a lambda chosen by a proper procedure
rather than by hand. The test set is not touched here.
"""
from __future__ import annotations

import json
import time

from sklearn.metrics import roc_auc_score

from .. import config
from . import trainers


def main() -> None:
    cfg = config.load()
    ml_root = cfg.data_root / "ml"
    manifest = json.loads((ml_root / "manifest.json").read_text())
    target = int(cfg.ml.get("tune_rows", 1_000_000))
    scale = min(manifest["scales"], key=lambda s: abs(s["rows"] - target))
    train, valid = ml_root / scale["label"] / "train.parquet", ml_root / "valid.parquet"
    print(f"tuning lambda on {scale['rows']:,} training reviews, scored on {manifest['valid']['rows']:,} validation reviews")

    results = []
    for lam in cfg.ml["grid"]:
        params = {**cfg.ml, "reg_param": float(lam)}
        t0 = time.perf_counter()
        proba, y, info = trainers.sklearn(train, valid, params)
        auc = roc_auc_score(y, proba)
        results.append({"reg_param": float(lam), "valid_auc": round(float(auc), 5),
                        "n_iter": info["n_iter"], "seconds": round(time.perf_counter() - t0, 2)})
        print(f"  lambda={lam:<8g} validation AUC {auc:.5f}  ({info['n_iter']} iterations)")
    best = max(results, key=lambda r: r["valid_auc"])
    out = {"train_scale": scale["label"], "train_rows": scale["rows"], "valid_rows": manifest["valid"]["rows"],
           "grid": results, "best_reg_param": best["reg_param"]}
    cfg.results_dir.mkdir(exist_ok=True)
    (cfg.results_dir / "ml_tuning.json").write_text(json.dumps(out, indent=2))
    print(f"best lambda = {best['reg_param']:g} -> results/ml_tuning.json")


if __name__ == "__main__":
    main()
