"""The benchmark workload: six analytical queries, defined once and implemented per engine.

Every engine module in scalebench.engines exposes

    run(query, fmt, scale_dir, variant="default", threads=0) -> pandas.DataFrame

and must return the columns listed in SPEC[query]["columns"]. scalebench.check verifies that
all engines agree, so timing differences are never caused by engines answering different
questions.

Reviews columns: user_id, asin, parent_asin, rating, title, text, ts, year,
                 verified_purchase, helpful_vote, n_images
Meta columns:    parent_asin, title, main_category, store, price, average_rating, rating_number
"""
from __future__ import annotations

from pathlib import Path

Q1_YEAR = 2020
Q1_MIN_HELPFUL = 5
Q3_TOP = 100
Q6_TOP = 20
KEYWORD = "great"

SPEC = {
    "q1": {
        "title": "Selective filter",
        "what": f"count and mean helpful votes of verified 5-star reviews from {Q1_YEAR} with >= {Q1_MIN_HELPFUL} helpful votes",
        "stresses": "predicate pushdown, partition pruning",
        "keys": [], "columns": ["n", "mean_helpful"],
        "needs": ["year", "rating", "verified_purchase", "helpful_vote"],
    },
    "q2": {
        "title": "Low-cardinality group-by",
        "what": "per (year, rating): count, mean helpful votes, share verified",
        "stresses": "scan speed, column projection",
        "keys": ["year", "rating"], "columns": ["year", "rating", "n", "mean_helpful", "share_verified"],
        "needs": ["year", "rating", "verified_purchase", "helpful_vote"],
    },
    "q3": {
        "title": "High-cardinality group-by",
        "what": f"the {Q3_TOP} most active users with their mean rating",
        "stresses": "hash aggregation over millions of groups, memory",
        "keys": ["user_id"], "columns": ["user_id", "n", "mean_rating"],
        "needs": ["user_id", "rating"],
    },
    "q4": {
        "title": "Distinct counts",
        "what": "distinct users and distinct items per year",
        "stresses": "exact count-distinct, memory",
        "keys": ["year"], "columns": ["year", "n_users", "n_items"],
        "needs": ["year", "user_id", "parent_asin"],
    },
    "q5": {
        "title": "Text scan",
        "what": f"per rating: mean review length and share of reviews containing '{KEYWORD}'",
        "stresses": "string processing on the widest column",
        "keys": ["rating"], "columns": ["rating", "n", "mean_len", "share_kw"],
        "needs": ["rating", "text"],
    },
    "q6": {
        "title": "Join + group-by",
        "what": f"the {Q6_TOP} stores with most reviews, with mean rating and mean price (reviews JOIN meta)",
        "stresses": "hash join, then aggregation",
        "keys": ["store"], "columns": ["store", "n", "mean_rating", "mean_price"],
        "needs": ["parent_asin", "rating"],
    },
}
QUERIES = list(SPEC)
META_NEEDS = ["parent_asin", "store", "price"]

FORMATS = {
    "csv": "reviews.csv",
    "parquet": "reviews.parquet",
    "parquet_snappy": "reviews_snappy.parquet",
    "parquet_part": "reviews_by_year",
}


def reviews_path(scale_dir: str | Path, fmt: str) -> Path:
    return Path(scale_dir) / FORMATS[fmt]


def meta_path(scale_dir: str | Path, fmt: str) -> Path:
    return Path(scale_dir) / ("meta.csv" if fmt == "csv" else "meta.parquet")
