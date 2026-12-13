"""Cloud database: PostgreSQL (UCloud "PostgreSQL Server" app) answering the same queries.

    PGHOST=<postgres job hostname> PGUSER=... PGPASSWORD=... PGDATABASE=... \\
    python -m cluster.pg_bench --scales 1e6,3e6,10e6

For each scale: load the reviews (COPY from the Parquet subset) and the metadata, ANALYZE,
then run Q1-Q6 `--repeats` times; then add indexes and run Q1-Q6 again. Logged per run to
results/postgres.jsonl: load time, table size on disk, query time.

What this measures, and what it does not: PostgreSQL is a row-store OLTP database run as a
managed service on the cloud. It must load (copy and convert) the data before it can query it;
DuckDB and Polars query the Parquet files where they lie. The comparison is about that trade-off,
not about a tuned data warehouse.
"""
from __future__ import annotations

import argparse
import io
import os
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.dataset as ds

from cluster import common
from scalebench import queries as Q

REVIEWS_DDL = """CREATE TABLE {t} (user_id text, asin text, parent_asin text, rating double precision,
    title text, text text, ts timestamptz, year integer, verified_purchase boolean, helpful_vote integer,
    n_images integer, sample_key integer)"""
META_DDL = """CREATE TABLE {t} (parent_asin text, title text, main_category text, store text,
    price double precision, average_rating double precision, rating_number bigint)"""
REVIEW_COLS = ["user_id", "asin", "parent_asin", "rating", "title", "text", "ts", "year", "verified_purchase",
               "helpful_vote", "n_images", "sample_key"]
META_COLS = ["parent_asin", "title", "main_category", "store", "price", "average_rating", "rating_number"]


def sql(query: str, r: str, m: str) -> str:
    return {
        "q1": f"""SELECT count(*) AS n, avg(helpful_vote) AS mean_helpful FROM {r}
                  WHERE year = {Q.Q1_YEAR} AND rating = 5 AND verified_purchase AND helpful_vote >= {Q.Q1_MIN_HELPFUL}""",
        "q2": f"""SELECT year, rating, count(*) AS n, avg(helpful_vote) AS mean_helpful,
                         avg(verified_purchase::int) AS share_verified FROM {r} GROUP BY year, rating""",
        "q3": f"""SELECT user_id, count(*) AS n, avg(rating) AS mean_rating FROM {r} GROUP BY user_id
                  ORDER BY n DESC, user_id ASC LIMIT {Q.Q3_TOP}""",
        "q4": f"""SELECT year, count(DISTINCT user_id) AS n_users, count(DISTINCT parent_asin) AS n_items
                  FROM {r} GROUP BY year""",
        "q5": f"""SELECT rating, count(*) AS n, avg(length(coalesce(text, ''))) AS mean_len,
                         avg((strpos(lower(coalesce(text, '')), '{Q.KEYWORD}') > 0)::int) AS share_kw
                  FROM {r} GROUP BY rating""",
        "q6": f"""SELECT m.store, count(*) AS n, avg(rv.rating) AS mean_rating, avg(m.price) AS mean_price
                  FROM {r} rv JOIN {m} m ON rv.parent_asin = m.parent_asin
                  WHERE m.store IS NOT NULL AND m.store <> ''
                  GROUP BY m.store ORDER BY n DESC, m.store ASC LIMIT {Q.Q6_TOP}""",
    }[query]


def copy_parquet(cur, table: str, path, columns: list[str]) -> int:
    """Stream a Parquet dataset into PostgreSQL with COPY ... FROM STDIN (CSV), batch by batch."""
    n = 0
    dataset = ds.dataset(str(path), format="parquet")
    with cur.copy(f"COPY {table} ({', '.join(columns)}) FROM STDIN (FORMAT csv)") as copy:
        for batch in dataset.to_batches(columns=columns, batch_size=200_000):
            table = pa.Table.from_batches([batch])
            # PostgreSQL text cannot hold NUL bytes (0x00); a few reviews contain them. DuckDB, Polars
            # and Spark accept them, so this cleaning step is PostgreSQL-only (and counted in load_s).
            for i, field in enumerate(table.schema):
                if pa.types.is_string(field.type) or pa.types.is_large_string(field.type):
                    table = table.set_column(i, field.name, pc.replace_substring(table.column(i), "\x00", ""))
            buf = io.BytesIO()
            pacsv.write_csv(table, buf,
                            write_options=pacsv.WriteOptions(include_header=False))
            copy.write(buf.getvalue())
            n += batch.num_rows
    return n


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--scales", default="1e6,3e6,10e6")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--timeout", type=float, default=1800, help="seconds per query (statement_timeout)")
    ap.add_argument("--keep", action="store_true", help="keep the tables afterwards")
    args = ap.parse_args()

    import psycopg

    conn = psycopg.connect(autocommit=True)  # PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE from the environment
    cur = conn.cursor()
    version = cur.execute("SHOW server_version").fetchone()[0]
    settings = {k: cur.execute(f"SHOW {k}").fetchone()[0]
                for k in ("shared_buffers", "work_mem", "max_parallel_workers_per_gather")}
    common.log({"suite": "postgres_server", "version": version, "pghost": os.environ.get("PGHOST", ""), **settings},
               "postgres.jsonl")
    cur.execute(f"SET statement_timeout = {int(args.timeout * 1000)}")

    meta_t = "meta"
    for rows, d in common.pick_scales(args.scales):
        t = f"reviews_n{rows}"
        for name in (t, meta_t):
            cur.execute(f"DROP TABLE IF EXISTS {name}")
        cur.execute(REVIEWS_DDL.format(t=t))
        cur.execute(META_DDL.format(t=meta_t))
        t0 = time.perf_counter()
        loaded = copy_parquet(cur, t, d / "reviews.parquet", REVIEW_COLS)
        n_meta = copy_parquet(cur, meta_t, d / "meta.parquet", META_COLS)
        load_s = time.perf_counter() - t0
        t1 = time.perf_counter()
        cur.execute(f"ANALYZE {t}")
        cur.execute(f"ANALYZE {meta_t}")
        analyze_s = time.perf_counter() - t1
        size = cur.execute(f"SELECT pg_total_relation_size('{t}')").fetchone()[0]
        common.log({"suite": "postgres_load", "rows": rows, "loaded": loaded, "meta_rows": n_meta,
                    "load_s": round(load_s, 2), "analyze_s": round(analyze_s, 2), "table_bytes": size,
                    "parquet_bytes": sum(f.stat().st_size for f in (d / "reviews.parquet").glob("*.parquet"))},
                   "postgres.jsonl")

        for variant in ("noindex", "indexed"):
            if variant == "indexed":
                t2 = time.perf_counter()
                cur.execute(f"CREATE INDEX ON {t} (year, rating)")
                cur.execute(f"CREATE INDEX ON {t} (user_id)")
                cur.execute(f"CREATE INDEX ON {meta_t} (parent_asin)")
                cur.execute(f"ANALYZE {t}")
                common.log({"suite": "postgres_index", "rows": rows, "seconds": round(time.perf_counter() - t2, 2),
                            "table_bytes": cur.execute(f"SELECT pg_total_relation_size('{t}')").fetchone()[0]},
                           "postgres.jsonl")
            for q in Q.QUERIES:
                for rep in range(args.repeats):
                    rec = {"suite": "postgres", "engine": "postgres", "query": q, "rows": rows,
                           "variant": variant, "rep": rep}
                    t3 = time.perf_counter()
                    try:
                        cur.execute(sql(q, t, meta_t))
                        rec["rows_out"] = len(cur.fetchall())
                        rec["status"] = "ok"
                    except psycopg.errors.QueryCanceled:
                        rec["status"] = "timeout"
                    except psycopg.Error as e:
                        rec["status"], rec["error"] = "error", str(e).splitlines()[0][:300]
                    rec["seconds"] = round(time.perf_counter() - t3, 4)
                    common.log(rec, "postgres.jsonl")
                    if rec["status"] != "ok":
                        break
        if not args.keep:
            cur.execute(f"DROP TABLE IF EXISTS {t}")
    conn.close()


if __name__ == "__main__":
    main()
