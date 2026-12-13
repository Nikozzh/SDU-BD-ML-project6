# Results summary

Machine: 13th Gen Intel(R) Core(TM) i5-13400F, 16 logical cores, 23.5 GB RAM, Linux-6.18.58.1-microsoft-standard-WSL2-x86_64-with-glibc2.39
Libraries: pandas 3.1.1, polars 2.2.0, duckdb 2.0.1, dask 2026.11.0, pyspark 4.3.0, pyarrow 26.0.1, plotly 7.2.0, bokeh 3.10.2, holoviews 1.23.2, datashader 0.19.1

## Median time to answer (s), Parquet, 17,158,550 rows

| query   |   dask |   duckdb |   pandas |   polars |   spark |
|:--------|-------:|---------:|---------:|---------:|--------:|
| q1      |  0.304 |    0.052 |    0.212 |    0.025 |   1.692 |
| q2      |  0.466 |    0.069 |    0.734 |    0.071 |   2.324 |
| q3      |  6.658 |    0.81  |    9.612 |    1.041 |   5.697 |
| q4      |  6.079 |    1.061 |    5.902 |    1.375 |   7.437 |
| q5      |  4.078 |    1.665 |    9.881 |    1.541 |   9.353 |
| q6      |  2.766 |    0.608 |    4.397 |    0.599 |   7.148 |

## Peak memory (MB), Parquet, 17,158,550 rows

| query   |   dask |   duckdb |   pandas |   polars |   spark |
|:--------|-------:|---------:|---------:|---------:|--------:|
| q1      |   1045 |      179 |      944 |      191 |     814 |
| q2      |   1606 |      199 |     1533 |      406 |    1535 |
| q3      |   4362 |     2150 |     3142 |     2070 |    4758 |
| q4      |   4585 |     2418 |     3130 |     2672 |    7087 |
| q5      |   8365 |     3305 |     9599 |     1708 |    4202 |
| q6      |   3127 |     1149 |     2921 |     1446 |    4494 |

## Storage layouts at the largest scale

| layout         |   gb_on_disk |   write_s |
|:---------------|-------------:|----------:|
| csv            |       6.0388 |   180.861 |
| parquet        |       2.3428 |    38.326 |
| parquet_snappy |       3.8252 |   102.906 |
| parquet_part   |       2.279  |    60.168 |

## Optimisation speed-ups at the largest scale

| strategy                                       | case       |   baseline_s |   optimised_s |   speedup |
|:-----------------------------------------------|:-----------|-------------:|--------------:|----------:|
| Lazy scan instead of eager read (Polars)       | Q1         |        1.807 |         0.025 |    73.174 |
| Lazy scan instead of eager read (Polars)       | Q2         |        1.526 |         0.071 |    21.4   |
| Lazy scan instead of eager read (Polars)       | Q3         |        2.185 |         1.041 |     2.098 |
| Column projection (Pandas)                     | Q1         |        2.78  |         0.212 |    13.133 |
| Column projection (Pandas)                     | Q2         |        2.85  |         0.734 |     3.88  |
| Column projection (Pandas)                     | Q3         |       11.152 |         9.612 |     1.16  |
| Parquet instead of CSV (Q2)                    | Pandas     |        4.627 |         0.734 |     6.299 |
| Parquet instead of CSV (Q2)                    | Polars     |        1.023 |         0.071 |    14.349 |
| Parquet instead of CSV (Q2)                    | DuckDB     |        0.919 |         0.069 |    13.36  |
| Parquet instead of CSV (Q2)                    | Dask       |        5.975 |         0.466 |    12.816 |
| Parquet instead of CSV (Q2)                    | PySpark    |        5.259 |         2.324 |     2.263 |
| Partition pruning (Q1)                         | Pandas     |        0.212 |         0.319 |     0.663 |
| Partition pruning (Q1)                         | Polars     |        0.025 |         0.013 |     1.871 |
| Partition pruning (Q1)                         | DuckDB     |        0.052 |         0.032 |     1.636 |
| Partition pruning (Q1)                         | Dask       |        0.304 |         0.491 |     0.62  |
| Partition pruning (Q1)                         | PySpark    |        1.692 |         1.387 |     1.22  |
| Caching featurised data (Spark, 4-model sweep) | 2.78M rows |      295.699 |       221.266 |     1.336 |
| Pre-aggregated cube (dashboard query)          | DuckDB     |        0.085 |         0.002 |    39.574 |

## Failed configurations

none

## ML: largest training set each trainer completed

| trainer            |     rows |   train_s |   mem_mb |    auc |   balanced_accuracy |   f1_negative |
|:-------------------|---------:|----------:|---------:|-------:|--------------------:|--------------:|
| spark_grid_cache   |  2779843 |   221.266 |  10576.6 | 0.9551 |              0.795  |        0.6828 |
| spark_grid_nocache |  9268408 |   777.345 |  11140   | 0.9448 |              0.7581 |        0.6232 |
| spark              |  9268408 |   230.4   |  10343   | 0.9448 |              0.7581 |        0.6232 |
| sklearn            |  9268408 |   174.859 |  13122.1 | 0.9866 |              0.9025 |        0.8585 |
| sgd_stream         | 15750987 |   617.385 |   1996.5 | 0.9864 |              0.9071 |        0.8617 |

ML failures:

| trainer          |     rows | failure   |
|:-----------------|---------:|:----------|
| sklearn          | 15750987 | oom       |
| spark            | 15750987 | timeout   |
| spark_grid_cache |  9268408 | oom       |
