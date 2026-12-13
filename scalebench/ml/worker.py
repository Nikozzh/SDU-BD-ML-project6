"""Train and evaluate ONE (trainer, scale) combination in this process.

    python -m scalebench.ml.worker --trainer spark --scale n1000000

Same contract as scalebench.worker: a fresh process per run, last stdout line is
"RESULT <json>". train_s covers reading the training file, featurisation and fitting; for the
grid trainers it covers the whole sweep. Library import and Spark's JVM start are reported
separately as startup_s.
"""
from __future__ import annotations

import argparse
import importlib
import json
import os
import time

from .. import config


def metrics(y, proba) -> dict:
    from sklearn.metrics import accuracy_score, balanced_accuracy_score, f1_score, roc_auc_score
    pred = (proba >= 0.5).astype(int)
    return {"auc": round(float(roc_auc_score(y, proba)), 5),
            "accuracy": round(float(accuracy_score(y, pred)), 5),
            "balanced_accuracy": round(float(balanced_accuracy_score(y, pred)), 5),
            "f1_negative": round(float(f1_score(y, pred, pos_label=0)), 5),
            "n_test": int(len(y))}


def effective_params(cfg) -> dict:
    """config.toml [ml], with lambda replaced by the validation-tuned value if scalebench.ml.tune ran."""
    params = dict(cfg.ml)
    tuned = cfg.results_dir / "ml_tuning.json"
    if tuned.exists():
        params["reg_param"] = json.loads(tuned.read_text())["best_reg_param"]
    return params


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--trainer", required=True)
    ap.add_argument("--scale", required=True, help="subset label, e.g. n1000000")
    ap.add_argument("--threads", type=int, default=0)
    ap.add_argument("--max-iter", type=int, help="override [ml] max_iter (convergence experiment)")
    ap.add_argument("--standardization", action="store_true", help="Spark: standardise features (Spark's default)")
    args = ap.parse_args()
    if args.threads:
        os.environ["OMP_NUM_THREADS"] = str(args.threads)

    cfg = config.load()
    ml_root = cfg.data_root / "ml"
    params = effective_params(cfg)
    if args.max_iter:
        params["max_iter"] = args.max_iter
    params["standardization"] = args.standardization
    t0 = time.perf_counter()
    import pyarrow  # noqa: F401
    import sklearn.metrics  # noqa: F401
    trainers = importlib.import_module("scalebench.ml.trainers")
    if args.trainer in trainers.SPARK_TRAINERS:
        from ..engines.spark_engine import warmup
        warmup(args.threads)
    startup_s = time.perf_counter() - t0

    fn = trainers.TRAINERS[args.trainer]
    kwargs = {"threads": args.threads} if args.trainer in trainers.SPARK_TRAINERS else {}
    t1 = time.perf_counter()
    proba, y_test, info = fn(ml_root / args.scale / "train.parquet", ml_root / "test.parquet", params, **kwargs)
    train_s = time.perf_counter() - t1
    info["reg_param"] = params["reg_param"]
    out = {"startup_s": round(startup_s, 4), "train_s": round(train_s, 4), **metrics(y_test, proba), "info": info}
    print("RESULT " + json.dumps(out), flush=True)


if __name__ == "__main__":
    main()
