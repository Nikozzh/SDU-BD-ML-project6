"""Dask DataFrame: a task graph of pandas partitions, executed in parallel and out of core.

Uses the default threaded scheduler on one machine. Dask's query planner pushes column
selection into the Parquet reader by itself; for CSV it does not (measured: 4x slower on q2),
so the CSV path passes usecols= explicitly, and the same NA handling as Pandas
(keep_default_na=False, na_values=[""]; see pandas_engine).

Variants
    default   lazy graph over partitions, .compute() at the end
"""
from __future__ import annotations

import dask
import dask.dataframe as dd
import pandas as pd

from .. import queries as Q

CSV_BLOCKSIZE = "64MB"


def _reviews(scale_dir, fmt, columns):
    path = Q.reviews_path(scale_dir, fmt)
    if fmt == "csv":
        return dd.read_csv(path, blocksize=CSV_BLOCKSIZE, keep_default_na=False, na_values=[""], usecols=columns)
    df = dd.read_parquet(path)
    if fmt == "parquet_part":
        df = df.assign(year=df["year"].astype("int32"))
    return df


def _meta(scale_dir, fmt):
    path = Q.meta_path(scale_dir, fmt)
    return dd.read_csv(path, keep_default_na=False, na_values=[""], usecols=Q.META_NEEDS) if fmt == "csv" else dd.read_parquet(path)


def q1(df):
    sel = df[(df["year"] == Q.Q1_YEAR) & (df["rating"] == 5) & df["verified_purchase"]
             & (df["helpful_vote"] >= Q.Q1_MIN_HELPFUL)]["helpful_vote"]
    n, mean = dask.compute(sel.count(), sel.mean())
    return pd.DataFrame({"n": [n], "mean_helpful": [mean]})


def q2(df):
    return (df.groupby(["year", "rating"])
              .agg(n=("helpful_vote", "size"), mean_helpful=("helpful_vote", "mean"),
                   share_verified=("verified_purchase", "mean"))
              .reset_index().compute())


def q3(df):
    # split_out keeps the millions of groups spread over partitions instead of one giant
    # pandas frame; every user then lives in exactly one partition, so the global top-k is
    # the top-k of the per-partition top-k.
    g = (df.groupby("user_id")
           .agg(n=("rating", "size"), mean_rating=("rating", "mean"), split_out=max(1, df.npartitions))
           .reset_index())
    order = dict(by=["n", "user_id"], ascending=[False, True])
    top = g.map_partitions(lambda p: p.sort_values(**order).head(Q.Q3_TOP)).compute()
    return top.sort_values(**order).head(Q.Q3_TOP)


def q4(df):
    users, items = dask.compute(df.groupby("year")["user_id"].nunique(),
                                df.groupby("year")["parent_asin"].nunique())
    return pd.DataFrame({"n_users": users, "n_items": items}).rename_axis("year").reset_index()


def q5(df):
    text = df["text"].fillna("")
    tmp = df[["rating"]].assign(len=text.str.len(), kw=text.str.lower().str.contains(Q.KEYWORD, regex=False))
    return (tmp.groupby("rating")
               .agg(n=("len", "size"), mean_len=("len", "mean"), share_kw=("kw", "mean"))
               .reset_index().compute())


def q6(df, meta):
    meta = meta[meta["store"].notnull() & (meta["store"] != "")][Q.META_NEEDS]
    j = df[["parent_asin", "rating"]].merge(meta, on="parent_asin", how="inner")
    g = (j.groupby("store")
          .agg(n=("rating", "size"), mean_rating=("rating", "mean"), mean_price=("price", "mean"))
          .reset_index().compute())
    return g.sort_values(["n", "store"], ascending=[False, True]).head(Q.Q6_TOP)


def run(query, fmt, scale_dir, variant="default", threads=0):
    if threads:
        dask.config.set(num_workers=int(threads))
    df = _reviews(scale_dir, fmt, Q.SPEC[query]["needs"])
    if query == "q6":
        return q6(df, _meta(scale_dir, fmt))
    return globals()[query](df)
