"""Correctness gate: every engine, on every storage layout, must return the same answers.

    python -m scalebench.check [--scale n100000]

Runs all engines x formats x queries (plus the variants) on the smallest subset and compares
each result with the DuckDB-on-Parquet answer (floats to a relative tolerance of 1e-9).
Run this before benchmarking - a fast wrong answer is not a result.
"""
from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
from pathlib import Path

import pandas as pd

from . import config
from . import queries as Q
from .suites import VARIANTS

CHECK_FORMATS = ["parquet", "parquet_snappy", "parquet_part", "csv"]


def run_one(engine, query, fmt, scale_dir, variant, out):
    cmd = [sys.executable, "-m", "scalebench.worker", "--engine", engine, "--query", query, "--fmt", fmt,
           "--scale-dir", str(scale_dir), "--variant", variant, "--out", str(out)]
    proc = subprocess.run(cmd, capture_output=True, text=True, cwd=config.ROOT)
    if proc.returncode != 0:
        return None, proc.stderr.strip().splitlines()[-1] if proc.stderr.strip() else "failed"
    return pd.read_json(out, orient="split", dtype=False, precise_float=True), None


def same(a: pd.DataFrame, b: pd.DataFrame) -> str | None:
    try:
        pd.testing.assert_frame_equal(a, b, check_dtype=False, check_exact=False, rtol=1e-9, atol=1e-12)
    except AssertionError as err:
        return str(err).strip().splitlines()[-1]
    return None


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--scale", help="subset label, default: the smallest")
    args = ap.parse_args()
    cfg = config.load()
    scales = sorted((p for p in cfg.subsets_dir.iterdir() if p.is_dir()), key=lambda p: int(p.name[1:]))
    scale_dir = cfg.subsets_dir / args.scale if args.scale else scales[0]
    print(f"checking on {scale_dir.name}")

    failures = 0
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        for query in Q.QUERIES:
            ref, err = run_one("duckdb", query, "parquet", scale_dir, "default", tmp / "ref.json")
            if ref is None:
                sys.exit(f"reference run failed for {query}: {err}")
            cases = [(e, f, "default") for e in cfg.engines for f in CHECK_FORMATS]
            cases += [(e, f, v) for (e, v), spec in VARIANTS.items() if e in cfg.engines
                      for f in spec["formats"] if query in spec["queries"]]
            for engine, fmt, variant in cases:
                got, err = run_one(engine, query, fmt, scale_dir, variant, tmp / "got.json")
                problem = err if got is None else same(ref, got)
                tag = f"{query} {engine:<7} {fmt:<15} {variant:<10}"
                if problem:
                    failures += 1
                    print(f"FAIL  {tag} {problem}")
                else:
                    print(f"ok    {tag}")
    print(f"\n{failures} failure(s)")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
