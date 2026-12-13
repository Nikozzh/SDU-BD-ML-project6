#!/usr/bin/env bash
# "Initialization" script for the UCloud Spark Cluster app: installs the Python packages on EVERY node.
# Self-contained on purpose: with "Cache installed dependencies" UCloud runs this script on its own,
# away from the project folder, so it must not read other files.
# One package per pip call, so one package without a wheel for this Python cannot block the rest.
for pkg in pyarrow pandas numpy psutil duckdb polars scikit-learn matplotlib "psycopg[binary]"; do
  pip install --quiet --no-cache-dir "$pkg" || echo "WARNING: could not install $pkg"
done
python3 -c "import pyarrow, pandas, psutil, duckdb, polars; print('init ok')" || echo "WARNING: some packages missing"
exit 0
