"""Distributed ETL: raw JSON lines -> cleaned Parquet + nested subsets, done by Spark on the cluster.

    spark-submit ... cluster/ingest.py --categories Home_and_Kitchen Clothing_Shoes_and_Jewelry

The same cleaning rules as scalebench.data.ingest (DuckDB on one machine), so results are
comparable; two differences, both stated in the report:
  * duplicates on (user_id, asin, timestamp) are dropped with dropDuplicates (keeps an arbitrary
    copy, DuckDB kept the one with most helpful votes - duplicates are exact copies in practice);
  * sample_key = xxhash64(user_id, asin, timestamp) mod 1e6, Spark's hash instead of DuckDB's.

Subsets are nested ("sample_key < threshold") and written for each target row count below the
total; the full data is the largest subset. The ETL time itself is logged (suite = ingest).
"""
from __future__ import annotations

import argparse
import math
import os
import time

from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

from cluster import common

RAW_REVIEW = T.StructType([
    T.StructField("rating", T.DoubleType()), T.StructField("title", T.StringType()),
    T.StructField("text", T.StringType()), T.StructField("images", T.StringType()),  # raw JSON text of the list
    T.StructField("asin", T.StringType()), T.StructField("parent_asin", T.StringType()),
    T.StructField("user_id", T.StringType()), T.StructField("timestamp", T.LongType()),
    T.StructField("verified_purchase", T.BooleanType()), T.StructField("helpful_vote", T.LongType()),
])
RAW_META = T.StructType([
    T.StructField("parent_asin", T.StringType()), T.StructField("title", T.StringType()),
    T.StructField("main_category", T.StringType()), T.StructField("store", T.StringType()),
    T.StructField("price", T.StringType()), T.StructField("average_rating", T.DoubleType()),
    T.StructField("rating_number", T.LongType()),
])
DEFAULT_ROWS = [1_000_000, 3_000_000, 10_000_000, 0.25, 0.5]
ROWS_PER_FILE = 1_000_000   # ~100-150 MB of zstd Parquet per file


def clean_text(col):
    return F.regexp_replace(F.coalesce(F.col(col), F.lit("")), r"[\r\n\t]+", " ")


def du(path) -> int:
    return sum(os.path.getsize(os.path.join(d, f)) for d, _, fs in os.walk(path) for f in fs)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--categories", nargs="+", required=True)
    ap.add_argument("--rows", nargs="*", type=float, default=DEFAULT_ROWS,
                    help="subset sizes: row counts, or fractions of the full data when <= 1 (0.25 = a quarter)")
    ap.add_argument("--nodes", type=int, default=int(os.environ.get("NODES", "1")))
    args = ap.parse_args()

    spark = common.spark_session("p6-ingest")
    common.wait_for_executors(spark, args.nodes)
    info = common.cluster_info(spark)
    print("cluster:", info, flush=True)

    review_files = [str(common.RAW / f"{c}.jsonl") for c in args.categories]
    meta_files = [str(common.RAW / f"meta_{c}.jsonl") for c in args.categories]
    raw_bytes = sum(os.path.getsize(f) for f in review_files)
    common.SCALES.mkdir(parents=True, exist_ok=True)

    # ---- metadata (small: a few million products)
    t0 = time.perf_counter()
    meta = (spark.read.schema(RAW_META).json(meta_files)
            .where(F.col("parent_asin").isNotNull())
            .withColumn("title", clean_text("title"))
            .withColumn("price", F.expr("try_cast(price AS DOUBLE)"))
            .withColumn("_r", F.row_number().over(
                Window.partitionBy("parent_asin").orderBy(F.col("rating_number").desc_nulls_last())))
            .where("_r = 1").drop("_r"))
    meta_path = common.DATA / "meta.parquet"
    meta.coalesce(8).write.mode("overwrite").option("compression", "zstd").parquet(str(meta_path))
    meta_s = time.perf_counter() - t0
    n_meta = spark.read.parquet(str(meta_path)).count()
    print(f"meta: {n_meta:,} products in {meta_s:.1f}s", flush=True)

    # ---- reviews: parse, clean, dedupe, write the full data once
    t0 = time.perf_counter()
    reviews = (spark.read.schema(RAW_REVIEW).json(review_files)
               .where(F.col("rating").between(1, 5) & F.col("timestamp").isNotNull()
                      & F.col("user_id").isNotNull() & F.col("asin").isNotNull() & F.col("parent_asin").isNotNull())
               .dropDuplicates(["user_id", "asin", "timestamp"])
               .select("user_id", "asin", "parent_asin", "rating",
                       clean_text("title").alias("title"), clean_text("text").alias("text"),
                       F.timestamp_millis("timestamp").alias("ts"),
                       F.year(F.timestamp_millis("timestamp")).cast("int").alias("year"),
                       F.coalesce("verified_purchase", F.lit(False)).alias("verified_purchase"),
                       F.coalesce("helpful_vote", F.lit(0)).cast("int").alias("helpful_vote"),
                       F.coalesce(F.json_array_length("images"), F.lit(0)).cast("int").alias("n_images"),
                       F.pmod(F.xxhash64("user_id", "asin", "timestamp"), F.lit(1_000_000)).cast("int").alias("sample_key")))
    tmp_full = common.DATA / "_full_tmp.parquet"
    reviews.write.mode("overwrite").option("compression", "zstd").parquet(str(tmp_full))
    full_s = time.perf_counter() - t0
    full = spark.read.parquet(str(tmp_full))
    n = full.count()
    print(f"reviews: {n:,} rows in {full_s:.1f}s", flush=True)

    # ---- nested subsets: rows < n get "sample_key < threshold"; the full data becomes the largest scale
    for d in common.SCALES.glob("n*"):  # remove subsets of an earlier ingest
        os.system(f"rm -rf '{d}'")
    subsets = []
    for target in sorted({int(r * n) if r <= 1 else int(r) for r in args.rows} - {n}):
        if target >= n:
            continue
        thr = math.ceil(target / n * 1_000_000)
        out = common.SCALES / f"n{target}"
        t1 = time.perf_counter()
        part = full.where(F.col("sample_key") < thr)
        part.coalesce(max(1, math.ceil(target / ROWS_PER_FILE))).write.mode("overwrite") \
            .option("compression", "zstd").parquet(str(out / "reviews.parquet"))
        rows = spark.read.parquet(str(out / "reviews.parquet")).count()
        subsets.append({"target": target, "rows": rows, "threshold": thr, "seconds": round(time.perf_counter() - t1, 2),
                        "bytes": du(out / "reviews.parquet")})
        print(f"subset n{target}: {rows:,} rows", flush=True)
    out = common.SCALES / f"n{n}"
    out.mkdir(parents=True, exist_ok=True)
    os.replace(tmp_full, out / "reviews.parquet")
    subsets.append({"target": n, "rows": n, "threshold": 1_000_000, "seconds": round(full_s, 2),
                    "bytes": du(out / "reviews.parquet")})
    for _, d in common.scale_dirs():
        link = d / "meta.parquet"
        if not link.exists():
            link.symlink_to(os.path.relpath(meta_path, d))

    common.log({"suite": "ingest", "categories": args.categories, "raw_bytes": raw_bytes,
                "reviews_rows": n, "reviews_seconds": round(full_s, 2), "reviews_bytes": subsets[-1]["bytes"],
                "meta_rows": n_meta, "meta_seconds": round(meta_s, 2), "subsets": subsets, **info})
    spark.stop()


if __name__ == "__main__":
    main()
