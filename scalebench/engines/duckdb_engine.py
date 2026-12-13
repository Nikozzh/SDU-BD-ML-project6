"""DuckDB: in-process columnar SQL engine, multi-threaded, spills to disk when memory runs out.

It queries the files in place - there is no load step.

Variants
    default   SQL straight over the CSV / Parquet files
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from .. import queries as Q


def _src(path, fmt):
    if fmt == "csv":
        return f"read_csv('{path}')"
    if fmt == "parquet_part":
        return f"read_parquet('{path}/*/*.parquet', hive_partitioning = true)"
    if Path(path).is_dir():  # a Parquet dataset written by Spark: a directory of part files
        return f"read_parquet('{path}/*.parquet')"
    return f"read_parquet('{path}')"


def sql(query, reviews, meta):
    return {
        "q1": f"""
            SELECT count(*) AS n, avg(helpful_vote) AS mean_helpful
            FROM {reviews}
            WHERE year = {Q.Q1_YEAR} AND rating = 5 AND verified_purchase AND helpful_vote >= {Q.Q1_MIN_HELPFUL}""",
        "q2": f"""
            SELECT year, rating, count(*) AS n, avg(helpful_vote) AS mean_helpful,
                   avg(CAST(verified_purchase AS INTEGER)) AS share_verified
            FROM {reviews} GROUP BY year, rating""",
        "q3": f"""
            SELECT user_id, count(*) AS n, avg(rating) AS mean_rating
            FROM {reviews} GROUP BY user_id
            ORDER BY n DESC, user_id ASC LIMIT {Q.Q3_TOP}""",
        "q4": f"""
            SELECT year, count(DISTINCT user_id) AS n_users, count(DISTINCT parent_asin) AS n_items
            FROM {reviews} GROUP BY year""",
        "q5": f"""
            SELECT rating, count(*) AS n, avg(length(coalesce(text, ''))) AS mean_len,
                   avg(CAST(contains(lower(coalesce(text, '')), '{Q.KEYWORD}') AS INTEGER)) AS share_kw
            FROM {reviews} GROUP BY rating""",
        "q6": f"""
            SELECT m.store, count(*) AS n, avg(r.rating) AS mean_rating, avg(m.price) AS mean_price
            FROM {reviews} r JOIN {meta} m ON r.parent_asin = m.parent_asin
            WHERE m.store IS NOT NULL AND m.store <> ''
            GROUP BY m.store
            ORDER BY n DESC, m.store ASC LIMIT {Q.Q6_TOP}""",
    }[query]


def run(query, fmt, scale_dir, variant="default", threads=0):
    con = duckdb.connect()
    if threads:
        con.execute(f"SET threads = {int(threads)}")
    reviews = _src(Q.reviews_path(scale_dir, fmt), fmt)
    meta = _src(Q.meta_path(scale_dir, fmt), "csv" if fmt == "csv" else "parquet")
    return con.execute(sql(query, reviews, meta)).df()
