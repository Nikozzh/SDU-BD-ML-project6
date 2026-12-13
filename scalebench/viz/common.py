"""Data and styling shared by the three dashboard implementations and the render benchmark."""
from __future__ import annotations

import json

import duckdb
import pandas as pd

from .. import config

# Star rating is ordered, so it gets one hue from light to dark, not five unrelated hues.
RATING_COLORS = {1: "#86b6ef", 2: "#5598e7", 3: "#2a78d6", 4: "#1c5cab", 5: "#0d366b"}
SEQUENTIAL = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"]
ACCENT = "#2a78d6"
INK, INK_MUTED, GRID, SURFACE = "#0b0b0b", "#52514e", "#e6e5e0", "#fcfcfb"
SUBSETS = {"All reviews": "TRUE", "Verified purchases": "verified_purchase"}


def cube_path(cfg=None, scale: str | None = None):
    cfg = cfg or config.load()
    if scale is None:
        scale = json.loads(cfg.manifest_path.read_text())["scales"][-1]["label"]
    return cfg.data_root / "agg" / scale / "cube_month.parquet"


def monthly(subset: str, cfg=None) -> pd.DataFrame:
    """month, rating, n - one row per month and star rating."""
    return duckdb.sql(f"""
        SELECT month, CAST(rating AS INTEGER) AS rating, sum(n) AS n
        FROM '{cube_path(cfg)}' WHERE {SUBSETS[subset]} GROUP BY month, rating ORDER BY month, rating""").df()


def monthly_mean(subset: str, cfg=None) -> pd.DataFrame:
    """month, n, mean_rating."""
    return duckdb.sql(f"""
        SELECT month, sum(n) AS n, sum(rating * n) / sum(n) AS mean_rating
        FROM '{cube_path(cfg)}' WHERE {SUBSETS[subset]} GROUP BY month ORDER BY month""").df()


def year_rating_share(cfg=None) -> pd.DataFrame:
    """year, rating, share - the share of each year's reviews that gave this rating."""
    return duckdb.sql(f"""
        SELECT year, CAST(rating AS INTEGER) AS rating,
               sum(n) / sum(sum(n)) OVER (PARTITION BY year) AS share
        FROM '{cube_path(cfg)}' GROUP BY year, rating ORDER BY year, rating""").df()


def points(n: int, cfg=None) -> pd.DataFrame:
    """A sample of reviews: text_len, helpful_vote, rating (first n rows of the stored sample)."""
    cfg = cfg or config.load()
    return duckdb.sql(f"SELECT * FROM '{cfg.data_root / 'agg' / 'points.parquet'}' LIMIT {int(n)}").df()
