"""PySpark in local mode: the distributed engine, here with all "executors" on one machine.

The JVM start-up is measured separately (startup_s) and is not part of the query time,
because a Spark session normally lives for a whole analysis.

Tuning that departs from the defaults (both are standard for local mode):
  * spark.sql.shuffle.partitions = 2 x cores instead of 200
  * spark.driver.memory from config.toml (default: 40 % of physical RAM)

Variants
    default   DataFrame API, lazy plan, Catalyst optimizer, .toPandas() at the end
"""
from __future__ import annotations

import os

import psutil
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .. import config
from .. import queries as Q

# ts stays a string in the CSV schema: no query reads it, and Spark prunes unread CSV columns.
REVIEW_SCHEMA = T.StructType([
    T.StructField("user_id", T.StringType()), T.StructField("asin", T.StringType()),
    T.StructField("parent_asin", T.StringType()), T.StructField("rating", T.DoubleType()),
    T.StructField("title", T.StringType()), T.StructField("text", T.StringType()),
    T.StructField("ts", T.StringType()), T.StructField("year", T.IntegerType()),
    T.StructField("verified_purchase", T.BooleanType()), T.StructField("helpful_vote", T.IntegerType()),
    T.StructField("n_images", T.IntegerType()),
])
META_SCHEMA = T.StructType([
    T.StructField("parent_asin", T.StringType()), T.StructField("title", T.StringType()),
    T.StructField("main_category", T.StringType()), T.StructField("store", T.StringType()),
    T.StructField("price", T.DoubleType()), T.StructField("average_rating", T.DoubleType()),
    T.StructField("rating_number", T.LongType()),
])

_spark = None


def session(threads=0):
    global _spark
    if _spark is None:
        cfg = config.load()
        cores = int(threads) or os.cpu_count() or 1
        # The JVM grows towards its heap limit even when it does not need it, so the heap must leave
        # room under the benchmark's memory cap (mem_cap_frac of RAM) for JVM overhead + Python.
        default_gb = max(1, int(psutil.virtual_memory().total * 0.4 / 2**30))
        memory = cfg.spark_driver_memory or f"{default_gb}g"
        _spark = (SparkSession.builder.appName("scalebench")
                  .master(f"local[{cores}]")
                  .config("spark.driver.memory", memory)
                  .config("spark.sql.shuffle.partitions", str(2 * cores))
                  .config("spark.ui.enabled", "false")
                  .config("spark.ui.showConsoleProgress", "false")
                  .config("spark.sql.session.timeZone", "UTC")
                  .config("spark.local.dir", str(cfg.data_root / "tmp"))
                  .getOrCreate())
        _spark.sparkContext.setLogLevel("ERROR")
    return _spark


def _read(spark, path, is_csv, schema):
    if is_csv:
        return spark.read.csv(str(path), header=True, schema=schema, quote='"', escape='"')
    return spark.read.parquet(str(path))


def q1(df):
    return (df.where((F.col("year") == Q.Q1_YEAR) & (F.col("rating") == 5) & F.col("verified_purchase")
                     & (F.col("helpful_vote") >= Q.Q1_MIN_HELPFUL))
              .agg(F.count("*").alias("n"), F.avg("helpful_vote").alias("mean_helpful")))


def q2(df):
    return (df.groupBy("year", "rating")
              .agg(F.count("*").alias("n"), F.avg("helpful_vote").alias("mean_helpful"),
                   F.avg(F.col("verified_purchase").cast("int")).alias("share_verified")))


def q3(df):
    return (df.groupBy("user_id")
              .agg(F.count("*").alias("n"), F.avg("rating").alias("mean_rating"))
              .orderBy(F.desc("n"), F.asc("user_id")).limit(Q.Q3_TOP))


def q4(df):
    return df.groupBy("year").agg(F.countDistinct("user_id").alias("n_users"),
                                  F.countDistinct("parent_asin").alias("n_items"))


def q5(df):
    text = F.coalesce(F.col("text"), F.lit(""))
    return (df.select("rating", F.length(text).alias("len"),
                      F.lower(text).contains(Q.KEYWORD).cast("int").alias("kw"))
              .groupBy("rating")
              .agg(F.count("*").alias("n"), F.avg("len").alias("mean_len"), F.avg("kw").alias("share_kw")))


def q6(df, meta):
    meta = meta.where(F.col("store").isNotNull() & (F.col("store") != "")).select(*Q.META_NEEDS)
    return (df.select("parent_asin", "rating").join(meta, "parent_asin", "inner")
              .groupBy("store")
              .agg(F.count("*").alias("n"), F.avg("rating").alias("mean_rating"), F.avg("price").alias("mean_price"))
              .orderBy(F.desc("n"), F.asc("store")).limit(Q.Q6_TOP))


def warmup(threads=0):
    """Start the JVM; called by the worker before the clock starts."""
    session(threads).range(1).count()


def run(query, fmt, scale_dir, variant="default", threads=0):
    spark = session(threads)
    df = _read(spark, Q.reviews_path(scale_dir, fmt), fmt == "csv", REVIEW_SCHEMA)
    if query == "q6":
        meta = _read(spark, Q.meta_path(scale_dir, fmt), fmt == "csv", META_SCHEMA)
        return q6(df, meta).toPandas()
    return globals()[query](df).toPandas()
