"""Pandas: eager, single-threaded, everything in memory.

Variants
    default   read only the columns the query needs (usecols= / columns=)

CSV is read with keep_default_na=False, na_values=[""]: by default pandas turns review texts
such as "NA", "N/A" or "null" into missing values, which changed the Q5 answer on the real
data (caught by scalebench.check). Only a truly empty field counts as missing.
    noproj    read every column, then query            -> cost of skipping column projection
    chunked   CSV only, q1/q2: read_csv(chunksize=...) and combine partial aggregates
                                                         -> constant memory, "chunked processing"
"""
from __future__ import annotations

import pandas as pd

from .. import queries as Q

CHUNK_ROWS = 250_000


def _reviews(scale_dir, fmt, columns):
    path = Q.reviews_path(scale_dir, fmt)
    if fmt == "csv":
        return pd.read_csv(path, keep_default_na=False, na_values=[""], usecols=columns)
    df = pd.read_parquet(path, columns=columns)
    if fmt == "parquet_part" and "year" in df.columns:  # partition column arrives as a categorical
        df["year"] = df["year"].astype("int32")
    return df


def _meta(scale_dir, fmt, columns):
    path = Q.meta_path(scale_dir, fmt)
    return pd.read_csv(path, keep_default_na=False, na_values=[""], usecols=columns) if fmt == "csv" else pd.read_parquet(path, columns=columns)


def q1(df):
    sel = df.loc[(df["year"] == Q.Q1_YEAR) & (df["rating"] == 5) & df["verified_purchase"]
                 & (df["helpful_vote"] >= Q.Q1_MIN_HELPFUL), "helpful_vote"]
    return pd.DataFrame({"n": [len(sel)], "mean_helpful": [sel.mean()]})


def q2(df):
    return (df.groupby(["year", "rating"])
              .agg(n=("helpful_vote", "size"), mean_helpful=("helpful_vote", "mean"),
                   share_verified=("verified_purchase", "mean"))
              .reset_index())


def q3(df):
    g = df.groupby("user_id").agg(n=("rating", "size"), mean_rating=("rating", "mean")).reset_index()
    return g.sort_values(["n", "user_id"], ascending=[False, True]).head(Q.Q3_TOP)


def q4(df):
    return (df.groupby("year")
              .agg(n_users=("user_id", "nunique"), n_items=("parent_asin", "nunique"))
              .reset_index())


def q5(df):
    text = df["text"].fillna("")
    tmp = pd.DataFrame({"rating": df["rating"], "len": text.str.len(),
                        "kw": text.str.lower().str.contains(Q.KEYWORD, regex=False)})
    return (tmp.groupby("rating")
               .agg(n=("len", "size"), mean_len=("len", "mean"), share_kw=("kw", "mean"))
               .reset_index())


def q6(df, meta):
    meta = meta[meta["store"].notna() & (meta["store"] != "")]
    j = df.merge(meta, on="parent_asin", how="inner")
    g = (j.groupby("store")
          .agg(n=("rating", "size"), mean_rating=("rating", "mean"), mean_price=("price", "mean"))
          .reset_index())
    return g.sort_values(["n", "store"], ascending=[False, True]).head(Q.Q6_TOP)


def _chunked(query, scale_dir):
    """q1/q2 over a CSV without ever holding more than CHUNK_ROWS rows."""
    reader = pd.read_csv(Q.reviews_path(scale_dir, "csv"), keep_default_na=False, na_values=[""], usecols=Q.SPEC[query]["needs"], chunksize=CHUNK_ROWS)
    if query == "q1":
        n, total = 0, 0
        for chunk in reader:
            sel = chunk.loc[(chunk["year"] == Q.Q1_YEAR) & (chunk["rating"] == 5) & chunk["verified_purchase"]
                            & (chunk["helpful_vote"] >= Q.Q1_MIN_HELPFUL), "helpful_vote"]
            n += len(sel)
            total += int(sel.sum())
        return pd.DataFrame({"n": [n], "mean_helpful": [total / n if n else float("nan")]})
    if query == "q2":
        parts = [chunk.groupby(["year", "rating"])
                      .agg(n=("helpful_vote", "size"), s_helpful=("helpful_vote", "sum"),
                           s_verified=("verified_purchase", "sum"))
                 for chunk in reader]
        g = pd.concat(parts).groupby(level=[0, 1]).sum().reset_index()
        g["mean_helpful"] = g["s_helpful"] / g["n"]
        g["share_verified"] = g["s_verified"] / g["n"]
        return g[Q.SPEC["q2"]["columns"]]
    raise ValueError("the chunked variant implements q1 and q2 only")


def run(query, fmt, scale_dir, variant="default", threads=0):
    if variant == "chunked":
        if fmt != "csv":
            raise ValueError("chunked is a CSV variant")
        return _chunked(query, scale_dir)
    project = variant != "noproj"
    df = _reviews(scale_dir, fmt, Q.SPEC[query]["needs"] if project else None)
    if query == "q6":
        return q6(df, _meta(scale_dir, fmt, Q.META_NEEDS if project else None))
    return globals()[query](df)
