"""Run ONE (engine, query, format, scale, variant) measurement in this process.

    python -m scalebench.worker --engine polars --query q3 --fmt parquet --scale-dir data/subsets/n1000000

The orchestrator (scalebench.bench) starts a fresh worker for every single run, so that
  * peak memory belongs to exactly one query,
  * nothing is cached inside the engine between runs,
  * a crash or an out-of-memory kill costs one data point, not the whole benchmark.

The clock covers "files on disk -> answer as a pandas DataFrame" (read + compute +
materialise). Library import and Spark's JVM start are reported separately as startup_s.
The last stdout line is "RESULT <json>".
"""
from __future__ import annotations

import argparse
import importlib
import json
import os
import time

from . import queries as Q


def canonical(df, query):
    """Same column order, row order and dtypes whatever engine produced the frame."""
    import pandas as pd

    spec = Q.SPEC[query]
    df = pd.DataFrame(df)[spec["columns"]].copy()
    for col in df.columns:
        if col in ("user_id", "store"):
            df[col] = df[col].astype(str)
        elif col in ("year", "n", "n_users", "n_items"):
            df[col] = df[col].astype("int64")
        else:
            df[col] = df[col].astype("float64")
    if spec["keys"]:
        df = df.sort_values(spec["keys"])
    return df.reset_index(drop=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--engine", required=True)
    ap.add_argument("--query", required=True, choices=Q.QUERIES)
    ap.add_argument("--fmt", default="parquet", choices=list(Q.FORMATS))
    ap.add_argument("--scale-dir", required=True)
    ap.add_argument("--variant", default="default")
    ap.add_argument("--threads", type=int, default=0, help="0 = engine default (all cores)")
    ap.add_argument("--out", help="write the canonical result here (JSON) for the correctness check")
    args = ap.parse_args()

    if args.threads:  # must be set before the engine library is imported
        os.environ["POLARS_MAX_THREADS"] = str(args.threads)
        os.environ["OMP_NUM_THREADS"] = str(args.threads)

    t0 = time.perf_counter()
    import pandas  # noqa: F401  - every engine hands back a pandas frame; keep these imports
    import pyarrow  # noqa: F401   out of the timed section for all of them alike
    engine = importlib.import_module(f"scalebench.engines.{args.engine}_engine")
    if hasattr(engine, "warmup"):
        engine.warmup(args.threads)
    startup_s = time.perf_counter() - t0

    t1 = time.perf_counter()
    result = engine.run(args.query, args.fmt, args.scale_dir, variant=args.variant, threads=args.threads)
    elapsed_s = time.perf_counter() - t1

    result = canonical(result, args.query)
    if args.out:
        result.to_json(args.out, orient="split", double_precision=15)
    print("RESULT " + json.dumps({"startup_s": round(startup_s, 4), "elapsed_s": round(elapsed_s, 4),
                                  "rows_out": int(len(result))}), flush=True)


if __name__ == "__main__":
    main()
