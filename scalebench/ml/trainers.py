"""The same sentiment model, trained four ways.

Model in every trainer: hashed unigram counts (2^18 buckets) -> TF-IDF -> L2 row normalisation
-> L2-regularised logistic regression. The regularisation strength lambda is given in Spark's
convention (mean log-loss + lambda/2 ||w||^2) and translated for scikit-learn, so all trainers
minimise the same objective:
    LogisticRegression(C = 1 / (lambda * n_train)),   SGDClassifier(alpha = lambda).
The two libraries use different hash functions and slightly different IDF smoothing, so the
models are equivalent, not bit-identical; test-set AUC should agree to about 0.01.

    sklearn             scikit-learn, everything in memory, L-BFGS. Single machine, mostly one core.
    sgd_stream          scikit-learn out of core: reads the training file in batches, pass 1
                        counts document frequencies, then `sgd_epochs` passes of averaged SGD
                        with partial_fit. Memory stays flat whatever the data size.
    spark               Spark ML Pipeline (RegexTokenizer, HashingTF, IDF, Normalizer,
                        LogisticRegression) in local mode, all cores.
    spark_grid_nocache  Spark, featurise once, then fit one model per value in `grid` WITHOUT
                        caching the features: every fit re-reads and re-featurises the data.
    spark_grid_cache    the same, with the featurised DataFrame persisted (memory, spilling to
                        disk) before the first fit.

Note for the caching experiment: Spark's LogisticRegression already persists its training
instances during ONE fit when the input is not cached, so the iterations of a single fit never
re-read the file. What explicit caching saves is the repeated read + featurisation across
SEVERAL fits, which is what hyper-parameter search does. The grid variants measure exactly that.

Convergence (found on the real data, Movies_and_TV): with this objective Spark's L-BFGS hits
max_iter long before converging. scikit-learn reached AUC 0.986 in 57-73 iterations; Spark gave
0.966 after 100 and 0.976 after 300 iterations at 1M reviews, and its AUC FELL as the data grew
(fixed iteration budget). Switching on Spark's standardization (its default) did not help:
0.925 after 300 iterations, because the penalty then barely touches rare words. The reported
Spark runs use max_iter = 100; the time / memory / caching comparisons are unaffected, the
accuracy gap is reported as a finding (results/ml_spark_maxiter100.jsonl, README).

Every trainer returns (positive-class probabilities on the test set, test labels, info dict).
"""
from __future__ import annotations

import numpy as np

TOKEN_PATTERN = r"(?u)\b\w+\b"   # scikit-learn: runs of word characters
SPARK_SPLIT = r"(?U)\W+"         # Spark: split on runs of non-word characters (Unicode-aware)


def _read(path, columns=("text", "label")):
    import pyarrow.parquet as pq
    table = pq.read_table(path, columns=list(columns))
    return table.column("text").to_pylist(), table.column("label").to_numpy()


def _hashing(cfg):
    from sklearn.feature_extraction.text import HashingVectorizer
    return HashingVectorizer(n_features=int(cfg["num_features"]), token_pattern=TOKEN_PATTERN, lowercase=True,
                             alternate_sign=False, norm=None, dtype=np.float32)


# ------------------------------------------------------------------ scikit-learn
def sklearn(train_path, test_path, cfg):
    from sklearn.feature_extraction.text import TfidfTransformer
    from sklearn.linear_model import LogisticRegression

    texts, y = _read(train_path)
    hv = _hashing(cfg)
    tfidf = TfidfTransformer(norm="l2", smooth_idf=True)
    X = tfidf.fit_transform(hv.transform(texts))
    del texts
    lam = float(cfg["reg_param"])
    # scikit-learn runs to its own convergence criterion; sklearn_max_iter is only a safety cap
    model = LogisticRegression(C=1.0 / (lam * X.shape[0]), solver="lbfgs",
                               max_iter=int(cfg.get("sklearn_max_iter", 1000)))
    model.fit(X, y)
    test_texts, y_test = _read(test_path)
    proba = model.predict_proba(tfidf.transform(hv.transform(test_texts)))[:, 1]
    return proba, y_test, {"n_iter": int(model.n_iter_[0]), "n_train": int(X.shape[0])}


def sgd_stream(train_path, test_path, cfg):
    import pyarrow.parquet as pq
    from sklearn.linear_model import SGDClassifier
    from sklearn.preprocessing import normalize

    hv = _hashing(cfg)
    batch_rows = int(cfg["sgd_batch_rows"])
    n_features = int(cfg["num_features"])

    def batches():
        with pq.ParquetFile(train_path) as fh:
            for batch in fh.iter_batches(batch_size=batch_rows, columns=["text", "label"]):
                yield batch.column("text").to_pylist(), batch.column("label").to_numpy()

    df, n = np.zeros(n_features, dtype=np.int64), 0          # pass 1: document frequencies
    for texts, _ in batches():
        X = hv.transform(texts)
        X.data[:] = 1
        df += np.asarray(X.sum(axis=0)).ravel().astype(np.int64)
        n += len(texts)
    idf = (np.log((1 + n) / (1 + df)) + 1).astype(np.float32)   # same formula as TfidfTransformer

    def featurise(texts):
        X = hv.transform(texts)
        X.data *= idf[X.indices]
        return normalize(X)

    # average=True (averaged SGD) converges to the batch solution in 2 passes; plain SGD did not
    # (test AUC 0.64 vs 0.69 on the synthetic check data).
    model = SGDClassifier(loss="log_loss", alpha=float(cfg["reg_param"]), learning_rate="optimal", average=True,
                          random_state=0)
    for _ in range(int(cfg["sgd_epochs"])):                      # passes 2..: SGD over the batches
        for texts, y in batches():
            model.partial_fit(featurise(texts), y, classes=np.array([0, 1]))
    test_texts, y_test = _read(test_path)
    proba = model.predict_proba(featurise(test_texts))[:, 1]
    return proba, y_test, {"n_train": n, "epochs": int(cfg["sgd_epochs"]), "batch_rows": batch_rows}


# ------------------------------------------------------------------------- Spark
def _spark_stages(cfg):
    from pyspark.ml.feature import IDF, HashingTF, Normalizer, RegexTokenizer
    return [RegexTokenizer(inputCol="text", outputCol="tokens", pattern=SPARK_SPLIT, gaps=True, toLowercase=True),
            HashingTF(inputCol="tokens", outputCol="tf", numFeatures=int(cfg["num_features"])),
            IDF(inputCol="tf", outputCol="tfidf"),
            Normalizer(inputCol="tfidf", outputCol="features", p=2.0)]


def _lr(cfg, reg_param):
    from pyspark.ml.classification import LogisticRegression
    # standardization=False: scikit-learn does not standardise, and the features are already L2-normalised
    return LogisticRegression(featuresCol="features", labelCol="label", regParam=float(reg_param), elasticNetParam=0.0,
                              maxIter=int(cfg["max_iter"]), standardization=bool(cfg.get("standardization", False)),
                              fitIntercept=True)


def _spark_predict(model, spark, test_path):
    from pyspark.ml.functions import vector_to_array
    from pyspark.sql import functions as F
    pdf = (model.transform(spark.read.parquet(str(test_path)))
                .select(F.col("label").cast("int").alias("label"), vector_to_array("probability")[1].alias("p"))
                .toPandas())
    return pdf["p"].to_numpy(), pdf["label"].to_numpy()


def _train_df(spark, train_path):
    from pyspark.sql import functions as F
    return spark.read.parquet(str(train_path)).withColumn("label", F.col("label").cast("double"))


def spark(train_path, test_path, cfg, threads=0):
    from pyspark.ml import Pipeline

    from ..engines.spark_engine import session
    sp = session(threads)
    model = Pipeline(stages=_spark_stages(cfg) + [_lr(cfg, cfg["reg_param"])]).fit(_train_df(sp, train_path))
    proba, y_test = _spark_predict(model, sp, test_path)
    lr = model.stages[-1]
    return proba, y_test, {"n_iter": int(lr.summary.totalIterations)}


def _spark_grid(train_path, test_path, cfg, cache, threads=0):
    """Featurise once, then fit one LR per grid value (a regularisation sweep).

    The test AUC of every grid value is recorded, which shows how sensitive the model is to
    lambda. It is NOT used to pick a model: choosing lambda on the test set would leak it. The
    headline metrics are those of the configured reg_param (or the first grid value).
    """
    import time

    from pyspark import StorageLevel
    from pyspark.ml import Pipeline, PipelineModel
    from sklearn.metrics import roc_auc_score

    from ..engines.spark_engine import session
    sp = session(threads)
    train = _train_df(sp, train_path)
    featuriser = Pipeline(stages=_spark_stages(cfg)).fit(train)          # one pass to learn the IDF
    feats = featuriser.transform(train).select("features", "label")
    if cache:
        feats = feats.persist(StorageLevel.MEMORY_AND_DISK)
        feats.count()                                                     # materialise the cache now
    fits, headline = [], None
    target = float(cfg["reg_param"]) if float(cfg["reg_param"]) in map(float, cfg["grid"]) else float(cfg["grid"][0])
    for reg in cfg["grid"]:
        t0 = time.perf_counter()
        lr_model = _lr(cfg, reg).fit(feats)
        model = PipelineModel(stages=featuriser.stages + [lr_model])
        proba, y_test = _spark_predict(model, sp, test_path)
        auc = roc_auc_score(y_test, proba)
        fits.append({"reg_param": reg, "fit_s": round(time.perf_counter() - t0, 3), "auc": round(auc, 5)})
        if float(reg) == target:
            headline = (proba, y_test)
    if cache:
        feats.unpersist()
    return headline[0], headline[1], {"grid": fits, "headline_reg_param": target}


def spark_grid_nocache(train_path, test_path, cfg, threads=0):
    return _spark_grid(train_path, test_path, cfg, cache=False, threads=threads)


def spark_grid_cache(train_path, test_path, cfg, threads=0):
    return _spark_grid(train_path, test_path, cfg, cache=True, threads=threads)


TRAINERS = {"sklearn": sklearn, "sgd_stream": sgd_stream, "spark": spark,
            "spark_grid_nocache": spark_grid_nocache, "spark_grid_cache": spark_grid_cache}
SPARK_TRAINERS = {"spark", "spark_grid_nocache", "spark_grid_cache"}
