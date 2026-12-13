"""Exploratory figures of the dataset itself (the report's data section).

    python -m scalebench.eda

Computed with DuckDB over the full cleaned table, so it works at any size. Writes
    figures/eda_overview.pdf|png   four panels:
        a  reviews per year
        b  star-rating distribution (and the sentiment label it induces)
        c  review length by star rating (median and interquartile range)
        d  concentration: share of all reviews written by the most active x % of users,
           and received by the most reviewed x % of items (a Lorenz-style curve)
    results/tables/eda_*.csv       the numbers behind each panel
    results/eda_facts.json         headline numbers for the text (row counts, time span, ...)
"""
from __future__ import annotations

import json

import duckdb
import matplotlib
import numpy as np

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter, PercentFormatter

from . import config
from .analyze import ACCENT, COL, FULL, INK, MUTED, save  # noqa: F401  (shared style)

RATING_COLORS = {1: "#86b6ef", 2: "#5598e7", 3: "#2a78d6", 4: "#1c5cab", 5: "#0d366b"}
CURVE_POINTS = [0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.3, 0.5, 0.7, 1.0]


def compact(v, _=None):
    if v >= 1e6:
        return f"{v / 1e6:.3g}M"
    if v >= 1e3:
        return f"{v / 1e3:.3g}k"
    return f"{v:g}"


def concentration(con, src, key):
    """Share of reviews covered by the top x share of `key` values, for x in CURVE_POINTS."""
    n_keys = con.execute(f"SELECT count(DISTINCT {key}) FROM {src}").fetchone()[0]
    rows = []
    for x in CURVE_POINTS:
        k = max(1, round(n_keys * x))
        share = con.execute(f"""
            WITH c AS (SELECT count(*) AS n FROM {src} GROUP BY {key})
            SELECT (SELECT sum(n) FROM (SELECT n FROM c ORDER BY n DESC LIMIT {k})) / (SELECT sum(n) FROM c)
        """).fetchone()[0]
        rows.append({"top_share": x, "review_share": float(share)})
    return n_keys, rows


def main() -> None:
    cfg = config.load()
    src = f"'{cfg.clean_dir / 'reviews.parquet'}'"
    con = duckdb.connect()
    con.execute(f"SET temp_directory = '{cfg.data_root / 'tmp'}'")
    tables = cfg.results_dir / "tables"
    tables.mkdir(parents=True, exist_ok=True)
    cfg.figures_dir.mkdir(parents=True, exist_ok=True)

    per_year = con.execute(f"SELECT year, count(*) AS n FROM {src} GROUP BY year ORDER BY year").df()
    ratings = con.execute(f"SELECT CAST(rating AS INTEGER) AS rating, count(*) AS n FROM {src} GROUP BY 1 ORDER BY 1").df()
    ratings["share"] = ratings["n"] / ratings["n"].sum()
    lengths = con.execute(f"""
        SELECT CAST(rating AS INTEGER) AS rating,
               quantile_cont(length(text), 0.25) AS q1, median(length(text)) AS med,
               quantile_cont(length(text), 0.75) AS q3, avg(length(text)) AS mean
        FROM {src} GROUP BY 1 ORDER BY 1""").df()
    n_users, users = concentration(con, src, "user_id")
    n_items, items = concentration(con, src, "parent_asin")
    facts = con.execute(f"""
        SELECT count(*) AS reviews, min(ts) AS first, max(ts) AS last,
               avg(CAST(verified_purchase AS INTEGER)) AS share_verified,
               avg(CAST(helpful_vote > 0 AS INTEGER)) AS share_with_helpful_votes,
               avg(rating) AS mean_rating
        FROM {src}""").df().iloc[0].to_dict()
    facts = {k: (str(v) if k in ("first", "last") else float(v)) for k, v in facts.items()}
    facts.update(users=int(n_users), items=int(n_items),
                 reviews_per_user_mean=facts["reviews"] / n_users, reviews_per_item_mean=facts["reviews"] / n_items,
                 top1pct_users_review_share=next(r["review_share"] for r in users if r["top_share"] == 0.01),
                 top1pct_items_review_share=next(r["review_share"] for r in items if r["top_share"] == 0.01))
    (cfg.results_dir / "eda_facts.json").write_text(json.dumps(facts, indent=2))
    per_year.to_csv(tables / "eda_reviews_per_year.csv", index=False)
    ratings.to_csv(tables / "eda_ratings.csv", index=False)
    lengths.to_csv(tables / "eda_length_by_rating.csv", index=False)
    import pandas as pd
    pd.concat([pd.DataFrame(users).assign(entity="users"), pd.DataFrame(items).assign(entity="items")]).to_csv(
        tables / "eda_concentration.csv", index=False)

    fig, axes = plt.subplots(2, 2, figsize=(FULL, 4.2))
    a, b, c, d = axes.flat

    a.bar(per_year["year"], per_year["n"], color=ACCENT, width=0.8)
    a.yaxis.set_major_formatter(FuncFormatter(compact))
    last = facts["last"][:10]
    partial = "" if last[5:7] == "12" else f" ({last[:4]} partial: data ends {last})"
    a.set_title(f"a  Reviews per year{partial}", loc="left")
    a.set_ylabel("reviews")
    a.grid(axis="x", visible=False)

    bars = b.bar(ratings["rating"], ratings["share"], color=[RATING_COLORS[r] for r in ratings["rating"]], width=0.7)
    b.bar_label(bars, labels=[f"{s:.0%}" for s in ratings["share"]], padding=2, fontsize=7, color=INK)
    b.set_xticks(range(1, 6), [f"{r}★" for r in range(1, 6)])
    b.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
    b.set_ylim(0, ratings["share"].max() * 1.18)
    b.set_title("b  Star ratings (ML label: 1–2★ negative, 4–5★ positive)", loc="left")
    b.set_ylabel("share of reviews")
    b.grid(axis="x", visible=False)

    c.errorbar(lengths["rating"], lengths["med"], yerr=[lengths["med"] - lengths["q1"], lengths["q3"] - lengths["med"]],
               fmt="o", color=ACCENT, capsize=3, markersize=5, linewidth=1.4)
    c.set_xticks(range(1, 6), [f"{r}★" for r in range(1, 6)])
    c.set_ylim(bottom=0)
    c.set_title("c  Review length: median and interquartile range", loc="left")
    c.set_ylabel("characters")
    c.grid(axis="x", visible=False)

    for rows, label, color, marker in ((users, f"users ({compact(n_users)})", "#2a78d6", "o"),
                                       (items, f"items ({compact(n_items)})", "#eb6834", "s")):
        d.plot([0] + [r["top_share"] for r in rows], [0] + [r["review_share"] for r in rows], color=color,
               marker=marker, markersize=3.5, label=label)
    eq = np.linspace(0, 1, 400)  # y = x, sampled densely so it stays correct on the symlog axis
    d.plot(eq, eq, color=MUTED, linewidth=0.8, linestyle="--", label="if everyone were equally active")
    d.set_xscale("symlog", linthresh=0.01)
    d.set_xlim(0, 1)
    d.set_ylim(0, 1.02)
    d.set_xticks([0, 0.01, 0.1, 1], ["0", "1%", "10%", "100%"])
    d.xaxis.set_minor_formatter(FuncFormatter(lambda v, _: ""))
    d.yaxis.set_major_formatter(PercentFormatter(1.0, decimals=0))
    d.set_xlabel("most active share of users / most reviewed share of items")
    d.set_ylabel("share of all reviews")
    d.set_title("d  Concentration of review activity", loc="left")
    d.legend(loc="upper left")
    fig.tight_layout(h_pad=1.2)
    save(fig, cfg, "eda_overview")
    print(f"{facts['reviews']:,.0f} reviews, {n_users:,} users, {n_items:,} items, {facts['first'][:10]} .. {facts['last'][:10]}")
    print(f"figures -> {cfg.figures_dir / 'eda_overview.pdf'}")


if __name__ == "__main__":
    main()
