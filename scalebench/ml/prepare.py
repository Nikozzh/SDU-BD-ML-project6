"""ML stage, step 1: labelled training sets per scale and one fixed test set.

    python -m scalebench.ml.prepare

Task: predict whether a review is positive (4-5 stars, label 1) or negative (1-2 stars,
label 0) from its title and text. 3-star reviews are ambiguous and left out.

Reads data/clean/reviews.parquet and writes
    data/ml/test.parquet              test_rows reviews with sample_key >= 990_000
    data/ml/valid.parquet             test_rows reviews with 980_000 <= sample_key < 990_000
                                      (for choosing lambda; see scalebench.ml.tune)
    data/ml/n<rows>/train.parquet     the reviews of the n<rows> benchmark subset, minus the
                                      validation and test regions, in random order (ORDER BY sample_key)
    data/ml/manifest.json             row counts and class balance per set

The test set is the same for every scale and every trainer, so accuracy differences come from
the training data and the method, never from a different test sample. Training sets are
nested like the benchmark subsets. They are stored in hash order, because the streaming SGD
trainer reads them batch by batch and must not see, say, all 2010 reviews first.
"""
from __future__ import annotations

import json
import time

import duckdb

from .. import config

TEST_REGION = 990_000   # sample_key in [990_000, 1_000_000) is reserved for testing
VALID_REGION = 980_000  # sample_key in [980_000, 990_000) is reserved for validation

COLUMNS = """CAST(CASE WHEN rating >= 4 THEN 1 ELSE 0 END AS TINYINT) AS label,
             trim(coalesce(title, '') || '. ' || coalesce(text, '')) AS text"""


def main() -> None:
    cfg = config.load()
    clean = cfg.clean_dir / "reviews.parquet"
    manifest = json.loads(cfg.manifest_path.read_text())
    out_root = cfg.data_root / "ml"
    out_root.mkdir(parents=True, exist_ok=True)
    tmp = cfg.data_root / "tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    con.execute(f"SET temp_directory = '{tmp}'")
    labelled = "rating <> 3"
    total = manifest["total_rows"]
    test_rows = int(cfg.ml.get("test_rows", 100_000))

    def describe(path):
        n, pos = con.execute(f"SELECT count(*), avg(label) FROM '{path}'").fetchone()
        return {"rows": n, "positive_share": round(pos or 0, 4), "bytes": path.stat().st_size}

    out = {"task": "label = 1 if rating >= 4, 0 if rating <= 2; rating 3 excluded",
           "test_region": f"sample_key >= {TEST_REGION}", "scales": []}
    test = out_root / "test.parquet"
    con.execute(f"""COPY (SELECT {COLUMNS} FROM '{clean}'
                          WHERE {labelled} AND sample_key >= {TEST_REGION}
                          ORDER BY sample_key LIMIT {test_rows})
                    TO '{test}' (FORMAT parquet, COMPRESSION zstd)""")
    out["test"] = describe(test)
    print(f"test: {out['test']['rows']:,} rows, {out['test']['positive_share']:.1%} positive")
    valid = out_root / "valid.parquet"
    con.execute(f"""COPY (SELECT {COLUMNS} FROM '{clean}'
                          WHERE {labelled} AND sample_key >= {VALID_REGION} AND sample_key < {TEST_REGION}
                          ORDER BY sample_key LIMIT {test_rows})
                    TO '{valid}' (FORMAT parquet, COMPRESSION zstd)""")
    out["valid"] = describe(valid)
    out["valid_region"] = f"{VALID_REGION} <= sample_key < {TEST_REGION}"
    print(f"validation: {out['valid']['rows']:,} rows, {out['valid']['positive_share']:.1%} positive")

    for scale in manifest["scales"]:
        threshold = 1_000_000 if scale["target_rows"] == total else round(1_000_000 * scale["target_rows"] / total)
        threshold = min(threshold, VALID_REGION)
        path = out_root / scale["label"] / "train.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        t0 = time.perf_counter()
        con.execute(f"""COPY (SELECT {COLUMNS} FROM '{clean}'
                              WHERE {labelled} AND sample_key < {threshold}
                              ORDER BY sample_key)
                        TO '{path}' (FORMAT parquet, COMPRESSION zstd, ROW_GROUP_SIZE 100000)""")
        entry = {"label": scale["label"], "subset_rows": scale["rows"], **describe(path),
                 "write_s": round(time.perf_counter() - t0, 2)}
        out["scales"].append(entry)
        print(f"{scale['label']:>12}: {entry['rows']:>12,} training rows, {entry['positive_share']:.1%} positive")
    (out_root / "manifest.json").write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
