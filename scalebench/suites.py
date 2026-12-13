"""What gets measured. Each suite answers one requirement of the project brief.

A "run" is (engine, variant, fmt, query, threads) at one data scale.

    engines   brief: "compare data-processing solutions ... as the amount of data increases"
              5 engines x 6 queries on the same Parquet file, every scale.
    storage   brief: "compare approaches to data storage or access"
              CSV vs Parquet (zstd / snappy) vs year-partitioned Parquet, plus chunked
              (pandas) and streamed (polars) access, on q1 (prunable) and q2 (full scan).
    optim     brief: "investigate at least one optimization strategy"
              lazy vs eager (polars), column projection (pandas), partition pruning
              (comes out of the storage suite), and parallelism (thread sweep).
"""
from __future__ import annotations

import os

from . import queries as Q

# Non-default variants: where they apply.
VARIANTS = {
    ("pandas", "noproj"): {"formats": ["parquet"], "queries": ["q1", "q2", "q3"]},
    ("pandas", "chunked"): {"formats": ["csv"], "queries": ["q1", "q2"]},
    ("polars", "eager"): {"formats": ["parquet"], "queries": ["q1", "q2", "q3"]},
    ("polars", "streaming"): {"formats": ["parquet", "csv"], "queries": ["q1", "q2", "q3"]},
}

STORAGE_FORMATS = ["csv", "parquet", "parquet_snappy", "parquet_part"]
STORAGE_QUERIES = ["q1", "q2"]
THREAD_ENGINES = ["polars", "duckdb", "dask", "spark"]
THREAD_QUERIES = ["q2", "q3"]


def thread_counts() -> list[int]:
    cores = os.cpu_count() or 1
    counts = [n for n in (1, 2, 4, 8, 16, 32) if n < cores]
    return counts + [cores]


def runs(suite: str, engines: list[str]) -> list[dict]:
    """The grid of one suite, without the scale dimension."""
    out = []

    def add(engine, variant, fmt, query, threads=0, scales="all"):
        if engine in engines:
            out.append({"suite": suite, "engine": engine, "variant": variant, "fmt": fmt,
                        "query": query, "threads": threads, "scales": scales})

    if suite == "engines":
        for engine in engines:
            for query in Q.QUERIES:
                add(engine, "default", "parquet", query)
    elif suite == "storage":
        for engine in engines:
            for fmt in STORAGE_FORMATS:
                for query in STORAGE_QUERIES:
                    add(engine, "default", fmt, query)
        for query in STORAGE_QUERIES:
            add("pandas", "chunked", "csv", query)
            add("polars", "streaming", "csv", query)
    elif suite == "optim":
        for query in VARIANTS[("polars", "eager")]["queries"]:
            add("polars", "default", "parquet", query)
            add("polars", "eager", "parquet", query)
            add("polars", "streaming", "parquet", query)
            add("pandas", "default", "parquet", query)
            add("pandas", "noproj", "parquet", query)
        for engine in THREAD_ENGINES:
            for query in THREAD_QUERIES:
                for n in thread_counts():
                    add(engine, "default", "parquet", query, threads=n, scales="largest")
    else:
        raise ValueError(f"unknown suite {suite!r}")
    return out


SUITES = ["engines", "storage", "optim"]
