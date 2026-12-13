"""Spark on the UCloud cluster: the benchmark queries, the join experiment and distributed ML.

    spark-submit ... cluster/bench.py --nodes 4 --suites queries,join,ml,kmeans --scales all

Run the SAME command on clusters of 1, 2 and 4 nodes (same machine type). Every measurement is
appended to results/cluster.jsonl with the cluster size, so the analysis can compute
  strong scaling  - fixed data, more nodes            (speed-up per added node)
  weak scaling    - data and nodes grow together       (does the time stay flat?)
  cost            - time x cores                       (is the speed-up worth paying for?)

Suites
  queries  Q1-Q6 of the local benchmark (scalebench.engines.spark_engine, unchanged)
  join     Q6 with the join strategy forced: broadcast (meta copied to every executor) vs
           sort-merge (both sides shuffled by key) vs Spark's own choice (AQE), and
           Q7: a join of two LARGE inputs that cannot be broadcast - every review joined to its
           author's statistics (rating relative to the user's mean), averaged per year
  ml       sentiment logistic regression (the same Spark ML pipeline as the local runs) on growing
           training sets; reports fit time and test AUC
  kmeans   user segmentation: per-user behaviour features -> StandardScaler -> k-means;
           a silhouette sweep over k once, then timed fits; cluster profiles are saved
"""
from __future__ import annotations

import argparse
import json
import math
import os
import time
import traceback

from pyspark.sql import functions as F

from cluster import common
from scalebench.engines import spark_engine as S

ML_TEST_KEY = 999_000          # reviews with sample_key >= this are the fixed test set (0.1 %)
ML_CFG = {"num_features": 262_144, "reg_param": 1e-6, "max_iter": 100, "standardization": False}


def q7(df):
    """Large-large join: every review joined to its author's statistics, then grouped."""
    users = df.groupBy("user_id").agg(F.avg("rating").alias("user_mean"), F.count("*").alias("user_n"))
    return (df.select("user_id", "year", "rating").join(users, "user_id")
              .where(F.col("user_n") >= 2)
              .groupBy("year")
              .agg(F.count("*").alias("n"), F.avg(F.col("rating") - F.col("user_mean")).alias("mean_rel_rating"))
              .orderBy("year"))


def q6_forced(df, meta, how):
    meta = meta.where(F.col("store").isNotNull() & (F.col("store") != "")).select("parent_asin", "store", "price")
    if how == "broadcast":
        meta = F.broadcast(meta)
    elif how == "sortmerge":
        meta = meta.hint("merge")
    return (df.select("parent_asin", "rating").join(meta, "parent_asin")
              .groupBy("store")
              .agg(F.count("*").alias("n"), F.avg("rating").alias("mean_rating"), F.avg("price").alias("mean_price"))
              .orderBy(F.desc("n"), F.asc("store")).limit(20))


class Runner:
    def __init__(self, spark, info, args):
        self.spark, self.info, self.args = spark, info, args

    def measure(self, base: dict, fn, repeats: int) -> list[dict]:
        """Run fn() `repeats` times; log each run. fn returns a dict of extra fields (or None)."""
        out = []
        for rep in range(repeats):
            rec = {**base, "rep": rep, "nodes": self.info["nodes"], "total_cores": self.info["total_cores"],
                   "executor_memory": self.info["executor_memory"]}
            try:
                with common.StageMeter(self.spark) as meter, common.time_limit(self.spark, self.args.timeout) as fired:
                    t0 = time.perf_counter()
                    extra = fn() or {}
                    rec["seconds"] = round(time.perf_counter() - t0, 4)
                rec.update(status="ok", **extra, **meter.delta)
            except Exception as e:  # noqa: BLE001 - one failed point must not stop the series
                rec["seconds"] = round(time.perf_counter() - t0, 4)
                timed_out = fired.is_set()
                msg = str(e)
                rec["status"] = "timeout" if timed_out else ("oom" if "OutOfMemory" in msg or "Java heap" in msg else "error")
                if rec["status"] == "error":
                    rec["error"] = msg.strip().splitlines()[0][:300] if msg.strip() else type(e).__name__
                    traceback.print_exc()
            common.log(rec)
            out.append(rec)
            if rec["status"] != "ok":
                break
        return out


# ------------------------------------------------------------------ suites
def suite_queries(r: Runner, scales):
    failed = set()
    for rows, d in scales:
        df = r.spark.read.parquet(str(d / "reviews.parquet"))
        meta = r.spark.read.parquet(str(d / "meta.parquet"))
        for q in ["q1", "q2", "q3", "q4", "q5", "q6"]:
            if q in failed:
                continue
            plan = (lambda q=q: S.q6(df, meta)) if q == "q6" else (lambda q=q: getattr(S, q)(df))
            recs = r.measure({"suite": "queries", "engine": "spark", "query": q, "rows": rows},
                             lambda: {"result_rows": len(plan().collect())}, r.args.repeats)
            if recs[-1]["status"] != "ok":
                failed.add(q)


def suite_join(r: Runner, scales):
    failed = set()
    for rows, d in scales:
        df = r.spark.read.parquet(str(d / "reviews.parquet"))
        meta = r.spark.read.parquet(str(d / "meta.parquet"))
        cases = [("q6", how, lambda how=how: q6_forced(df, meta, how)) for how in ("auto", "broadcast", "sortmerge")]
        cases.append(("q7", "auto", lambda: q7(df)))
        for q, how, plan in cases:
            if (q, how) in failed:
                continue
            recs = r.measure({"suite": "join", "engine": "spark", "query": q, "variant": how, "rows": rows},
                             lambda plan=plan: {"result_rows": len(plan().collect())}, r.args.repeats)
            if recs[-1]["status"] != "ok":
                failed.add((q, how))


def _labelled(spark, d):
    return (spark.read.parquet(str(d / "reviews.parquet"))
            .where(F.col("rating") != 3)
            .select("text", "sample_key", (F.col("rating") >= 4).cast("double").alias("label")))


def suite_ml(r: Runner, scales):
    from pyspark.ml import Pipeline
    from pyspark.ml.evaluation import BinaryClassificationEvaluator

    from scalebench.ml.trainers import _lr, _spark_stages

    full_rows, full_dir = common.scale_dirs()[-1]
    data = _labelled(r.spark, full_dir)
    test = data.where(F.col("sample_key") >= ML_TEST_KEY).cache()
    n_test = test.count()
    pool = data.where(F.col("sample_key") < ML_TEST_KEY)
    n_pool = pool.count()
    evaluator = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC")
    wanted = sorted({min(int(x), n_pool) for x in r.args.ml_rows})
    for target in wanted:
        thr = math.ceil(target / n_pool * ML_TEST_KEY)
        train = pool.where(F.col("sample_key") < thr)

        def fit(train=train):
            model = Pipeline(stages=_spark_stages(ML_CFG) + [_lr(ML_CFG, ML_CFG["reg_param"])]).fit(train)
            t_fit = time.perf_counter()
            auc = evaluator.evaluate(model.transform(test))
            lr = model.stages[-1]
            return {"auc": round(auc, 5), "n_iter": int(lr.summary.totalIterations),
                    "eval_s": round(time.perf_counter() - t_fit, 3), "n_test": n_test}

        recs = r.measure({"suite": "ml", "engine": "spark", "query": "logreg", "rows": target,
                          "max_iter": ML_CFG["max_iter"]}, fit, 1)
        if recs[-1]["status"] != "ok":
            break
    test.unpersist()


def _user_features(df, min_reviews):
    """One row per user with >= min_reviews reviews; heavy-tailed counts are log-transformed."""
    users = (df.groupBy("user_id").agg(
        F.count("*").alias("n_reviews"), F.avg("rating").alias("mean_rating"),
        F.stddev_pop("rating").alias("sd_rating"), F.avg("helpful_vote").alias("mean_helpful"),
        F.avg(F.col("verified_purchase").cast("int")).alias("share_verified"),
        F.avg(F.length("text")).alias("mean_len"), F.avg((F.col("n_images") > 0).cast("int")).alias("share_images"),
        ((F.max("ts").cast("long") - F.min("ts").cast("long")) / 86400.0).alias("active_days"))
        .where(F.col("n_reviews") >= min_reviews))
    return users.select("*",
                        F.log1p("n_reviews").alias("f_n"), F.col("mean_rating").alias("f_rating"),
                        F.col("sd_rating").alias("f_sd"), F.log1p("mean_helpful").alias("f_helpful"),
                        F.col("share_verified").alias("f_verified"), F.log1p("mean_len").alias("f_len"),
                        F.col("share_images").alias("f_images"), F.log1p("active_days").alias("f_days"))


FEATURES = ["f_n", "f_rating", "f_sd", "f_helpful", "f_verified", "f_len", "f_images", "f_days"]
PROFILE = ["n_reviews", "mean_rating", "sd_rating", "mean_helpful", "share_verified", "mean_len", "share_images", "active_days"]


def suite_kmeans(r: Runner, scales):
    from pyspark.ml import Pipeline
    from pyspark.ml.clustering import KMeans
    from pyspark.ml.evaluation import ClusteringEvaluator
    from pyspark.ml.feature import StandardScaler, VectorAssembler

    prep = [VectorAssembler(inputCols=FEATURES, outputCol="raw"),
            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)]

    # 1) choose k once, on the middle scale, by silhouette (fit + evaluate on a 200k-user sample)
    mid_rows, mid_dir = scales[len(scales) // 2]
    users = _user_features(r.spark.read.parquet(str(mid_dir / "reviews.parquet")), r.args.min_reviews)
    feats = Pipeline(stages=prep).fit(users).transform(users).select("features")
    n_users = feats.count()
    sample = feats.sample(fraction=min(1.0, 200_000 / max(n_users, 1)), seed=1).cache()
    sweep = {}
    for k in range(2, 9):
        model = KMeans(k=k, seed=1, maxIter=30).fit(sample)
        sweep[k] = ClusteringEvaluator(metricName="silhouette").evaluate(model.transform(sample))
    sample.unpersist()
    best_k = r.args.k or max(sweep, key=sweep.get)
    common.log({"suite": "kmeans_select", "rows": mid_rows, "n_users": n_users, "silhouette": sweep, "k": best_k,
                "nodes": r.info["nodes"]})

    # 2) timed: features + scaling + k-means on every scale
    for rows, d in scales:
        def fit(d=d):
            users = _user_features(r.spark.read.parquet(str(d / "reviews.parquet")), r.args.min_reviews)
            model = Pipeline(stages=prep + [KMeans(k=best_k, seed=1, maxIter=30, featuresCol="features")]).fit(users)
            km = model.stages[-1]
            return {"k": best_k, "n_iter": int(km.summary.numIter), "n_users": int(sum(km.summary.clusterSizes)),
                    "cost": float(km.summary.trainingCost), "_model": model, "_users": users}

        holder = {}

        def run(fit=fit):
            out = fit()
            holder.update(out)
            return {k: v for k, v in out.items() if not k.startswith("_")}

        recs = r.measure({"suite": "kmeans", "engine": "spark", "query": "kmeans", "rows": rows,
                          "min_reviews": r.args.min_reviews}, run, 1)
        if recs[-1]["status"] != "ok":
            break
        if (rows, d) == scales[-1] or (rows, d) == (mid_rows, mid_dir):
            prof = (holder["_model"].transform(holder["_users"])
                    .groupBy("prediction").agg(F.count("*").alias("users"), *[F.avg(c).alias(c) for c in PROFILE])
                    .orderBy("prediction").toPandas())
            common.log({"suite": "kmeans_profile", "rows": rows, "k": best_k,
                        "profiles": json.loads(prof.to_json(orient="records"))})


SUITES = {"queries": suite_queries, "join": suite_join, "ml": suite_ml, "kmeans": suite_kmeans}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--nodes", type=int, default=int(os.environ.get("NODES", "1")), help="nodes in this cluster")
    ap.add_argument("--suites", default="queries,join,ml,kmeans")
    ap.add_argument("--scales", default="all", help="'all', 'max' or row counts, e.g. 10e6,30e6")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--timeout", type=float, default=1800, help="seconds per measurement")
    ap.add_argument("--ml-rows", nargs="*", type=float, default=[1e6, 3e6, 10e6, 30e6, 1e12],
                    help="training-set sizes; anything above the data size means 'all'")
    ap.add_argument("--k", type=int, default=0, help="k for k-means; 0 = choose by silhouette")
    ap.add_argument("--min-reviews", type=int, default=3, help="k-means: users with at least this many reviews")
    args = ap.parse_args()

    spark = common.spark_session(f"p6-bench-{args.nodes}n")
    common.wait_for_executors(spark, args.nodes)
    cores = spark.sparkContext.defaultParallelism
    spark.conf.set("spark.sql.shuffle.partitions", str(max(8, 3 * cores)))
    info = common.cluster_info(spark)
    common.log({"suite": "cluster", **info, "args": vars(args)})
    if info["nodes"] != args.nodes:
        print(f"WARNING: asked for {args.nodes} nodes, Spark sees {info['nodes']}", flush=True)

    runner = Runner(spark, info, args)
    scales = common.pick_scales(args.scales)
    for name in args.suites.split(","):
        t0 = time.perf_counter()
        print(f"==== suite {name} on {len(scales)} scales", flush=True)
        try:
            SUITES[name](runner, scales)
        except Exception:  # noqa: BLE001 - keep going with the next suite
            traceback.print_exc()
        print(f"==== suite {name} done in {time.perf_counter() - t0:.0f}s", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
