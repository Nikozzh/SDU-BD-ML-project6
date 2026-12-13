"""Pre-aggregation for the dashboards, and the query-latency experiment that justifies it.

    python -m scalebench.viz.aggregate

An interactive chart cannot wait for a scan of the raw reviews on every click. This step
reduces each subset to a small "cube" (month x rating x verified -> count and sums) that
answers every dashboard question, and measures how long one dashboard query takes when it
is served from
    csv            the raw CSV
    parquet        the raw Parquet file
    parquet_part   the year-partitioned Parquet
    cube_file      the pre-aggregated cube, read from its Parquet file
    cube_memory    the cube cached in memory
at every data scale. Output: data/agg/<scale>/cube_month.parquet, a point sample for the
scatter plots (data/agg/points.parquet), and results/latency.json.

This is the optimisation strategy "aggregation + caching" from the brief; partition pruning
shows up in the same numbers because the query filters on a year range.
"""
from __future__ import annotations

import json
import statistics
import time

import duckdb

from .. import config
from .. import queries as Q

REPEATS = 15
MAX_POINTS = 1_000_000

CUBE_SQL = """
    SELECT CAST(date_trunc('month', ts) AS DATE) AS month, year, rating, verified_purchase,
           count(*) AS n, sum(helpful_vote) AS sum_helpful, sum(length(text)) AS sum_len
    FROM {src} GROUP BY ALL
"""
# The dashboard's main query: monthly volume and mean rating of verified reviews, 2015-2019.
RAW_QUERY = """
    SELECT CAST(date_trunc('month', CAST(ts AS TIMESTAMP)) AS DATE) AS month, count(*) AS n, avg(rating) AS mean_rating
    FROM {src} WHERE year BETWEEN 2015 AND 2019 AND verified_purchase GROUP BY 1 ORDER BY 1
"""
CUBE_QUERY = """
    SELECT month, sum(n) AS n, sum(rating * n) / sum(n) AS mean_rating
    FROM {src} WHERE year BETWEEN 2015 AND 2019 AND verified_purchase GROUP BY 1 ORDER BY 1
"""


def _src(path, fmt):
    if fmt == "csv":
        return f"read_csv('{path}')"
    if fmt == "parquet_part":
        return f"read_parquet('{path}/*/*.parquet', hive_partitioning = true)"
    return f"read_parquet('{path}')"


def _latency(con, sql, repeats=REPEATS):
    times, result = [], None
    for _ in range(repeats):
        t0 = time.perf_counter()
        result = con.execute(sql).fetchall()
        times.append(time.perf_counter() - t0)
    return statistics.median(times), result


def main() -> None:
    cfg = config.load()
    manifest = json.loads(cfg.manifest_path.read_text())
    agg_root = cfg.data_root / "agg"
    con = duckdb.connect()
    records = []
    for scale in manifest["scales"]:
        scale_dir = cfg.subsets_dir / scale["label"]
        out_dir = agg_root / scale["label"]
        out_dir.mkdir(parents=True, exist_ok=True)
        cube = out_dir / "cube_month.parquet"
        t0 = time.perf_counter()
        con.execute(f"COPY ({CUBE_SQL.format(src=_src(scale_dir / 'reviews.parquet', 'parquet'))}) "
                    f"TO '{cube}' (FORMAT parquet)")
        build_s = time.perf_counter() - t0
        cube_rows = con.execute(f"SELECT count(*) FROM '{cube}'").fetchone()[0]
        con.execute(f"CREATE OR REPLACE TABLE cube_mem AS SELECT * FROM '{cube}'")

        sources = {fmt: RAW_QUERY.format(src=_src(Q.reviews_path(scale_dir, fmt), fmt))
                   for fmt in ("csv", "parquet", "parquet_part")}
        sources["cube_file"] = CUBE_QUERY.format(src=f"read_parquet('{cube}')")
        sources["cube_memory"] = CUBE_QUERY.format(src="cube_mem")
        answers = {}
        for name, sql in sources.items():
            repeats = 3 if name == "csv" else REPEATS
            median_s, answers[name] = _latency(con, sql, repeats)
            records.append({"scale": scale["label"], "rows": scale["rows"], "source": name,
                            "median_s": round(median_s, 6), "repeats": repeats})
        ref = answers["parquet"]
        for name, ans in answers.items():  # the cube must give the same answer as the raw data
            ok = len(ans) == len(ref) and all(a[0] == b[0] and a[1] == b[1] and abs(a[2] - b[2]) < 1e-9
                                              for a, b in zip(ans, ref))
            if not ok:
                raise SystemExit(f"{name} disagrees with the raw Parquet answer at {scale['label']}")
        row = {r["source"]: r["median_s"] for r in records if r["scale"] == scale["label"]}
        print(f"{scale['label']:>10}: cube {cube_rows:,} rows built in {build_s:.2f}s | "
              + "  ".join(f"{k}={v * 1000:.1f}ms" for k, v in row.items()))
        records.append({"scale": scale["label"], "rows": scale["rows"], "source": "_cube_build",
                        "median_s": round(build_s, 4), "cube_rows": cube_rows, "repeats": 1})

    # Point sample for the scatter plots, from the largest subset.
    largest = cfg.subsets_dir / manifest["scales"][-1]["label"] / "reviews.parquet"
    n = min(MAX_POINTS, manifest["scales"][-1]["rows"])
    con.execute(f"""
        COPY (SELECT length(text) AS text_len, helpful_vote, rating
              FROM '{largest}' USING SAMPLE reservoir({n} ROWS) REPEATABLE (7))
        TO '{agg_root / 'points.parquet'}' (FORMAT parquet)""")
    cfg.results_dir.mkdir(exist_ok=True)
    (cfg.results_dir / "latency.json").write_text(json.dumps(records, indent=1))


if __name__ == "__main__":
    main()
