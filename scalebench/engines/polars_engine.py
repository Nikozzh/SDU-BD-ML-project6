"""Polars: multi-threaded, lazy query plans with an optimizer.

Variants
    default     scan_* + lazy plan; the optimizer pushes filters and column selection into the reader
    eager       read_* everything into memory first, then run the same plan
                                                  -> isolates what lazy evaluation buys
    streaming   lazy plan executed by the streaming engine (processes the data in batches)
                                                  -> out-of-core / "streamed access"
"""
from __future__ import annotations

import polars as pl

from .. import queries as Q


def _glob(path):
    """A Parquet dataset written by Spark is a directory of part files (plus .crc/_SUCCESS files)."""
    from pathlib import Path
    return f"{path}/*.parquet" if Path(path).is_dir() else path


def _reviews(scale_dir, fmt, eager):
    path = Q.reviews_path(scale_dir, fmt)
    if fmt == "parquet":
        path = _glob(path)
    if fmt == "csv":
        return pl.read_csv(path).lazy() if eager else pl.scan_csv(path)
    if fmt == "parquet_part":
        if eager:
            return pl.read_parquet(path, hive_partitioning=True).lazy()
        return pl.scan_parquet(path, hive_partitioning=True)
    return pl.read_parquet(path).lazy() if eager else pl.scan_parquet(path)


def _meta(scale_dir, fmt, eager):
    path = Q.meta_path(scale_dir, fmt)
    if fmt != "csv":
        path = _glob(path)
    if fmt == "csv":
        return pl.read_csv(path).lazy() if eager else pl.scan_csv(path)
    return pl.read_parquet(path).lazy() if eager else pl.scan_parquet(path)


def q1(lf):
    return (lf.filter((pl.col("year") == Q.Q1_YEAR) & (pl.col("rating") == 5) & pl.col("verified_purchase")
                      & (pl.col("helpful_vote") >= Q.Q1_MIN_HELPFUL))
              .select(n=pl.len(), mean_helpful=pl.col("helpful_vote").mean()))


def q2(lf):
    return (lf.group_by("year", "rating")
              .agg(n=pl.len(), mean_helpful=pl.col("helpful_vote").mean(),
                   share_verified=pl.col("verified_purchase").mean()))


def q3(lf):
    return (lf.group_by("user_id")
              .agg(n=pl.len(), mean_rating=pl.col("rating").mean())
              .sort(["n", "user_id"], descending=[True, False])
              .head(Q.Q3_TOP))


def q4(lf):
    return lf.group_by("year").agg(n_users=pl.col("user_id").n_unique(), n_items=pl.col("parent_asin").n_unique())


def q5(lf):
    text = pl.col("text").fill_null("")
    return (lf.select("rating", len=text.str.len_chars(),
                      kw=text.str.to_lowercase().str.contains(Q.KEYWORD, literal=True))
              .group_by("rating")
              .agg(n=pl.len(), mean_len=pl.col("len").mean(), share_kw=pl.col("kw").mean()))


def q6(lf, meta):
    meta = meta.filter(pl.col("store").is_not_null() & (pl.col("store") != "")).select(Q.META_NEEDS)
    return (lf.join(meta, on="parent_asin", how="inner")
              .group_by("store")
              .agg(n=pl.len(), mean_rating=pl.col("rating").mean(), mean_price=pl.col("price").mean())
              .sort(["n", "store"], descending=[True, False])
              .head(Q.Q6_TOP))


def run(query, fmt, scale_dir, variant="default", threads=0):
    eager = variant == "eager"
    lf = _reviews(scale_dir, fmt, eager)
    plan = q6(lf, _meta(scale_dir, fmt, eager)) if query == "q6" else globals()[query](lf)
    out = plan.collect(engine="streaming") if variant == "streaming" else plan.collect()
    return out.to_pandas()
