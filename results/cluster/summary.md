# Cluster and cloud-database results (medians over repeats)
Cluster run: 1 nodes, 16 cores, executor memory 28g, Spark 4.3.0, machine cpu-amd-zen5-16-vcpu  
Cluster run: 2 nodes, 32 cores, executor memory 28g, Spark 4.3.0, machine cpu-amd-zen5-16-vcpu  
Cluster run: 4 nodes, 64 cores, executor memory 28g, Spark 4.3.0, machine cpu-amd-zen5-16-vcpu  

| experiment | what | size/nodes | ... | seconds | derived |
|---|---|---|---|---|---|
| strong | Q1 filter | 132M | 1 | 0.30 | 1.00x |
| strong | Q1 filter | 132M | 2 | 0.16 | 1.88x |
| strong | Q1 filter | 132M | 4 | 0.15 | 2.03x |
| strong | Q2 group-by | 132M | 1 | 0.70 | 1.00x |
| strong | Q2 group-by | 132M | 2 | 0.39 | 1.82x |
| strong | Q2 group-by | 132M | 4 | 0.30 | 2.30x |
| strong | Q3 top users | 132M | 1 | 9.36 | 1.00x |
| strong | Q3 top users | 132M | 2 | 4.36 | 2.15x |
| strong | Q3 top users | 132M | 4 | 2.91 | 3.22x |
| strong | Q4 distinct | 132M | 1 | 17.00 | 1.00x |
| strong | Q4 distinct | 132M | 2 | 7.14 | 2.38x |
| strong | Q4 distinct | 132M | 4 | 4.41 | 3.85x |
| strong | Q5 text | 132M | 1 | 15.08 | 1.00x |
| strong | Q5 text | 132M | 2 | 7.29 | 2.07x |
| strong | Q5 text | 132M | 4 | 4.47 | 3.37x |
| strong | Q6 join (small) | 132M | 1 | 10.68 | 1.00x |
| strong | Q6 join (small) | 132M | 2 | 6.53 | 1.64x |
| strong | Q6 join (small) | 132M | 4 | 3.96 | 2.70x |
| strong | Q7 join (large) | 132M | 1 | 17.34 | 1.00x |
| strong | Q7 join (large) | 132M | 2 | 7.71 | 2.25x |
| strong | Q7 join (large) | 132M | 4 | 4.77 | 3.64x |
| strong | LogReg fit | 122M | 1 | 814.93 | 1.00x |
| strong | LogReg fit | 122M | 2 | 237.49 | 3.43x |
| strong | LogReg fit | 122M | 4 | 142.26 | 5.73x |
| strong | k-means | 132M | 1 | 113.82 | 1.00x |
| strong | k-means | 132M | 2 | 50.59 | 2.25x |
| strong | k-means | 132M | 4 | 29.99 | 3.80x |
| weak | Q1 filter | 33M | 1 | 0.13 | eff 1.00 |
| weak | Q1 filter | 66M | 2 | 0.10 | eff 1.27 |
| weak | Q1 filter | 132M | 4 | 0.15 | eff 0.88 |
| weak | Q2 group-by | 33M | 1 | 0.25 | eff 1.00 |
| weak | Q2 group-by | 66M | 2 | 0.24 | eff 1.01 |
| weak | Q2 group-by | 132M | 4 | 0.30 | eff 0.81 |
| weak | Q3 top users | 33M | 1 | 2.88 | eff 1.00 |
| weak | Q3 top users | 66M | 2 | 2.48 | eff 1.16 |
| weak | Q3 top users | 132M | 4 | 2.91 | eff 0.99 |
| weak | Q4 distinct | 33M | 1 | 5.16 | eff 1.00 |
| weak | Q4 distinct | 66M | 2 | 3.97 | eff 1.30 |
| weak | Q4 distinct | 132M | 4 | 4.41 | eff 1.17 |
| weak | Q5 text | 33M | 1 | 4.87 | eff 1.00 |
| weak | Q5 text | 66M | 2 | 4.67 | eff 1.04 |
| weak | Q5 text | 132M | 4 | 4.47 | eff 1.09 |
| weak | Q6 join (small) | 33M | 1 | 4.34 | eff 1.00 |
| weak | Q6 join (small) | 66M | 2 | 3.58 | eff 1.21 |
| weak | Q6 join (small) | 132M | 4 | 3.96 | eff 1.10 |
| weak | Q7 join (large) | 33M | 1 | 4.44 | eff 1.00 |
| weak | Q7 join (large) | 66M | 2 | 3.96 | eff 1.12 |
| weak | Q7 join (large) | 132M | 4 | 4.77 | eff 0.93 |
| weak | LogReg fit | 30M | 1 | 144.60 | eff 1.00 |
| weak | LogReg fit | 122M | 4 | 142.26 | eff 1.02 |
| weak | k-means | 33M | 1 | 32.78 | eff 1.00 |
| weak | k-means | 66M | 2 | 29.19 | eff 1.12 |
| weak | k-means | 132M | 4 | 29.99 | eff 1.09 |
| vs single | Q1 filter | 132M | DuckDB (1 node) | 0.22 |
| vs single | Q2 group-by | 132M | DuckDB (1 node) | 0.28 |
| vs single | Q3 top users | 132M | DuckDB (1 node) | 1.41 |
| vs single | Q4 distinct | 132M | DuckDB (1 node) | 1.97 |
| vs single | Q5 text | 132M | DuckDB (1 node) | 4.43 |
| vs single | Q6 join (small) | 132M | DuckDB (1 node) | 1.75 |
| vs single | Q7 join (large) | 132M | DuckDB (1 node) | 3.43 |
| vs single | Q1 filter | 132M | Polars (1 node) | 0.10 |
| vs single | Q2 group-by | 132M | Polars (1 node) | 0.23 |
| vs single | Q3 top users | 132M | Polars (1 node) | 2.16 |
| vs single | Q4 distinct | 132M | Polars (1 node) | 7.50 |
| vs single | Q5 text | 132M | Polars (1 node) | 3.16 |
| vs single | Q6 join (small) | 132M | Polars (1 node) | 2.70 |
| vs single | Q7 join (large) | 132M | Polars (1 node) | 5.65 |
| vs single | Q1 filter | 132M | Spark, 1 node | 0.30 |
| vs single | Q2 group-by | 132M | Spark, 1 node | 0.70 |
| vs single | Q3 top users | 132M | Spark, 1 node | 9.36 |
| vs single | Q4 distinct | 132M | Spark, 1 node | 17.00 |
| vs single | Q5 text | 132M | Spark, 1 node | 15.08 |
| vs single | Q6 join (small) | 132M | Spark, 1 node | 10.68 |
| vs single | Q7 join (large) | 132M | Spark, 1 node | 17.34 |
| vs single | Q1 filter | 132M | Spark, 2 nodes | 0.16 |
| vs single | Q2 group-by | 132M | Spark, 2 nodes | 0.39 |
| vs single | Q3 top users | 132M | Spark, 2 nodes | 4.36 |
| vs single | Q4 distinct | 132M | Spark, 2 nodes | 7.14 |
| vs single | Q5 text | 132M | Spark, 2 nodes | 7.29 |
| vs single | Q6 join (small) | 132M | Spark, 2 nodes | 6.53 |
| vs single | Q7 join (large) | 132M | Spark, 2 nodes | 7.71 |
| vs single | Q1 filter | 132M | Spark, 4 nodes | 0.15 |
| vs single | Q2 group-by | 132M | Spark, 4 nodes | 0.30 |
| vs single | Q3 top users | 132M | Spark, 4 nodes | 2.91 |
| vs single | Q4 distinct | 132M | Spark, 4 nodes | 4.41 |
| vs single | Q5 text | 132M | Spark, 4 nodes | 4.47 |
| vs single | Q6 join (small) | 132M | Spark, 4 nodes | 3.96 |
| vs single | Q7 join (large) | 132M | Spark, 4 nodes | 4.77 |
| cost | Q1 filter | 1 | 0.30 | 0.3 node-s |
| cost | Q2 group-by | 1 | 0.70 | 0.7 node-s |
| cost | Q3 top users | 1 | 9.36 | 9.4 node-s |
| cost | Q4 distinct | 1 | 17.00 | 17.0 node-s |
| cost | Q5 text | 1 | 15.08 | 15.1 node-s |
| cost | Q6 join (small) | 1 | 10.68 | 10.7 node-s |
| cost | Q7 join (large) | 1 | 17.34 | 17.3 node-s |
| cost | LogReg fit | 1 | 814.93 | 814.9 node-s |
| cost | k-means | 1 | 113.82 | 113.8 node-s |
| cost | Q1 filter | 2 | 0.16 | 0.3 node-s |
| cost | Q2 group-by | 2 | 0.39 | 0.8 node-s |
| cost | Q3 top users | 2 | 4.36 | 8.7 node-s |
| cost | Q4 distinct | 2 | 7.14 | 14.3 node-s |
| cost | Q5 text | 2 | 7.29 | 14.6 node-s |
| cost | Q6 join (small) | 2 | 6.53 | 13.1 node-s |
| cost | Q7 join (large) | 2 | 7.71 | 15.4 node-s |
| cost | LogReg fit | 2 | 237.49 | 475.0 node-s |
| cost | k-means | 2 | 50.59 | 101.2 node-s |
| cost | Q1 filter | 4 | 0.15 | 0.6 node-s |
| cost | Q2 group-by | 4 | 0.30 | 1.2 node-s |
| cost | Q3 top users | 4 | 2.91 | 11.6 node-s |
| cost | Q4 distinct | 4 | 4.41 | 17.7 node-s |
| cost | Q5 text | 4 | 4.47 | 17.9 node-s |
| cost | Q6 join (small) | 4 | 3.96 | 15.8 node-s |
| cost | Q7 join (large) | 4 | 4.77 | 19.1 node-s |
| cost | LogReg fit | 4 | 142.26 | 569.0 node-s |
| cost | k-means | 4 | 29.99 | 120.0 node-s |
| join (4 nodes) | Spark's choice (AQE) | 1M | 1.06 | 316 MiB |
| join (4 nodes) | Spark's choice (AQE) | 3M | 1.24 | 348 MiB |
| join (4 nodes) | Spark's choice (AQE) | 10M | 1.14 | 442 MiB |
| join (4 nodes) | Spark's choice (AQE) | 33M | 1.41 | 717 MiB |
| join (4 nodes) | Spark's choice (AQE) | 66M | 2.36 | 1090 MiB |
| join (4 nodes) | Spark's choice (AQE) | 132M | 4.01 | 1835 MiB |
| join (4 nodes) | broadcast join | 1M | 9.65 | 3 MiB |
| join (4 nodes) | broadcast join | 3M | 9.16 | 10 MiB |
| join (4 nodes) | broadcast join | 10M | 9.94 | 33 MiB |
| join (4 nodes) | broadcast join | 33M | 10.99 | 109 MiB |
| join (4 nodes) | broadcast join | 66M | 11.94 | 217 MiB |
| join (4 nodes) | broadcast join | 132M | 13.27 | 528 MiB |
| join (4 nodes) | sort-merge (shuffle) join | 1M | 1.14 | 316 MiB |
| join (4 nodes) | sort-merge (shuffle) join | 3M | 1.35 | 348 MiB |
| join (4 nodes) | sort-merge (shuffle) join | 10M | 1.16 | 442 MiB |
| join (4 nodes) | sort-merge (shuffle) join | 33M | 1.42 | 717 MiB |
| join (4 nodes) | sort-merge (shuffle) join | 66M | 2.35 | 1090 MiB |
| join (4 nodes) | sort-merge (shuffle) join | 132M | 4.06 | 1835 MiB |
| ml | 1 nodes | 1M | 53.4 | AUC 0.961 |
| ml | 1 nodes | 3M | 53.3 | AUC 0.954 |
| ml | 1 nodes | 10M | 74.6 | AUC 0.938 |
| ml | 1 nodes | 30M | 144.6 | AUC 0.933 |
| ml | 1 nodes | 122M | 814.9 | AUC 0.944 |
| ml | 2 nodes | 1M | 35.4 | AUC 0.961 |
| ml | 2 nodes | 3M | 33.2 | AUC 0.954 |
| ml | 2 nodes | 10M | 42.3 | AUC 0.938 |
| ml | 2 nodes | 30M | 75.5 | AUC 0.933 |
| ml | 2 nodes | 122M | 237.5 | AUC 0.944 |
| ml | 4 nodes | 1M | 35.4 | AUC 0.961 |
| ml | 4 nodes | 3M | 29.7 | AUC 0.954 |
| ml | 4 nodes | 10M | 36.0 | AUC 0.938 |
| ml | 4 nodes | 30M | 54.1 | AUC 0.933 |
| ml | 4 nodes | 122M | 142.3 | AUC 0.944 |
| kmeans | 1 nodes | 1M | 9.8 | 5,497 users, k=8 |
| kmeans | 1 nodes | 3M | 10.1 | 57,572 users, k=8 |
| kmeans | 1 nodes | 10M | 13.8 | 561,817 users, k=8 |
| kmeans | 1 nodes | 33M | 32.8 | 3,253,042 users, k=8 |
| kmeans | 1 nodes | 66M | 58.2 | 7,137,789 users, k=8 |
| kmeans | 1 nodes | 132M | 113.8 | 13,458,054 users, k=8 |
| kmeans | 2 nodes | 1M | 9.6 | 5,497 users, k=7 |
| kmeans | 2 nodes | 3M | 10.3 | 57,572 users, k=7 |
| kmeans | 2 nodes | 10M | 10.0 | 561,817 users, k=7 |
| kmeans | 2 nodes | 33M | 18.1 | 3,253,042 users, k=7 |
| kmeans | 2 nodes | 66M | 29.2 | 7,137,789 users, k=7 |
| kmeans | 2 nodes | 132M | 50.6 | 13,458,054 users, k=7 |
| kmeans | 4 nodes | 1M | 10.8 | 5,497 users, k=7 |
| kmeans | 4 nodes | 3M | 10.9 | 57,572 users, k=7 |
| kmeans | 4 nodes | 10M | 11.9 | 561,817 users, k=7 |
| kmeans | 4 nodes | 33M | 13.8 | 3,253,042 users, k=7 |
| kmeans | 4 nodes | 66M | 22.2 | 7,137,789 users, k=7 |
| kmeans | 4 nodes | 132M | 30.0 | 13,458,054 users, k=7 |

kmeans_select: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_select", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 4, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 33020999.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": 3253042.0, "silhouette": {"2": 0.3039260822809378, "3": 0.3067109755207938, "4": 0.3203847058190148, "5": 0.3267954948624784, "6": 0.36329395076360255, "7": 0.36545421157159635, "8": 0.29960410628517964}, "k": 7.0, "min_reviews": NaN, "cost": NaN, "profiles": NaN, "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_profile: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_profile", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 33020999.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": NaN, "silhouette": NaN, "k": 7.0, "min_reviews": NaN, "cost": NaN, "profiles": [{"prediction": 0, "users": 183576, "n_reviews": 3.5547511657, "mean_rating": 4.4740171731, "sd_rating": 0.5016225805, "mean_helpful": 0.2776013132, "share_verified": 0.9814616023, "mean_len": 98.5753759284, "share_images": 0.0177640583, "active_days": 9.1000911441}, {"prediction": 1, "users": 300021, "n_reviews": 4.9271151019, "mean_rating": 4.0941313907, "sd_rating": 0.912459059, "mean_helpful": 5.8865541773, "share_verified": 0.9458742119, "mean_len": 380.8194923562, "share_images": 0.078880057, "active_days": 1717.0160225835}, {"prediction": 2, "users": 73999, "n_reviews": 11.9686617387, "mean_rating": 4.2563300932, "sd_rating": 0.756284053, "mean_helpful": 0.9543099723, "share_verified": 0.2887080079, "mean_len": 369.1749691009, "share_images": 0.1678720902, "active_days": 1315.4888835716}, {"prediction": 3, "users": 499659, "n_reviews": 10.1809233898, "mean_rating": 4.3665003674, "sd_rating": 0.9077422785, "mean_helpful": 0.4888210928, "share_verified": 0.9668657345, "mean_len": 154.6053290465, "share_images": 0.0340229686, "active_days": 1924.7734119705}, {"prediction": 4, "users": 225116, "n_reviews": 4.0881767622, "mean_rating": 4.4501854476, "sd_rating": 0.5887756979, "mean_helpful": 1.4450394061, "share_verified": 0.9632122887, "mean_len": 206.9587767604, "share_images": 0.5079358329, "active_days": 1017.0674546566}, {"prediction": 5, "users": 825178, "n_reviews": 3.9095249752, "mean_rating": 3.3730927758, "sd_rating": 1.434754997, "mean_helpful": 0.3603902752, "share_verified": 0.9622589128, "mean_len": 146.7532661554, "share_images": 0.0369752087, "active_days": 1227.1215366641}, {"prediction": 6, "users": 1145493, "n_reviews": 3.8648625526, "mean_rating": 4.8085193379, "sd_rating": 0.2352596472, "mean_helpful": 0.2246666318, "share_verified": 0.9750909365, "mean_len": 108.8959019114, "share_images": 0.0123079776, "active_days": 1117.5449472541}], "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_profile: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_profile", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 132083996.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": NaN, "silhouette": NaN, "k": 7.0, "min_reviews": NaN, "cost": NaN, "profiles": [{"prediction": 0, "users": 2616089, "n_reviews": 17.9609703645, "mean_rating": 4.3342618968, "sd_rating": 1.0038705253, "mean_helpful": 0.492554818, "share_verified": 0.9683543613, "mean_len": 148.5152752778, "share_images": 0.038792886, "active_days": 2055.950607164}, {"prediction": 1, "users": 3964420, "n_reviews": 4.8903834609, "mean_rating": 4.8002629454, "sd_rating": 0.2620673561, "mean_helpful": 0.2219699045, "share_verified": 0.988176997, "mean_len": 102.3705765459, "share_images": 0.0205548565, "active_days": 1117.1757680784}, {"prediction": 2, "users": 3431984, "n_reviews": 4.9239413704, "mean_rating": 3.3316481322, "sd_rating": 1.4638824912, "mean_helpful": 0.338717543, "share_verified": 0.9852188293, "mean_len": 133.8577566981, "share_images": 0.0425444126, "active_days": 1244.4970908525}, {"prediction": 3, "users": 755036, "n_reviews": 5.8549353938, "mean_rating": 4.3138306631, "sd_rating": 0.735422208, "mean_helpful": 1.3672711248, "share_verified": 0.9700953521, "mean_len": 196.7290477836, "share_images": 0.5514927907, "active_days": 991.8759347344}, {"prediction": 4, "users": 816127, "n_reviews": 4.1835498642, "mean_rating": 4.3742326986, "sd_rating": 0.5887232766, "mean_helpful": 0.2754319651, "share_verified": 0.9836992016, "mean_len": 105.6219850744, "share_images": 0.018745771, "active_days": 4.0978686785}, {"prediction": 5, "users": 1011826, "n_reviews": 8.3679970667, "mean_rating": 3.9732504009, "sd_rating": 1.0470407058, "mean_helpful": 6.038519607, "share_verified": 0.950449536, "mean_len": 369.9278201486, "share_images": 0.1007391086, "active_days": 1930.2222088396}, {"prediction": 6, "users": 862572, "n_reviews": 7.6879553243, "mean_rating": 3.9938002854, "sd_rating": 0.9114612971, "mean_helpful": 0.5842356773, "share_verified": 0.5988627668, "mean_len": 221.951330797, "share_images": 0.0642540707, "active_days": 1411.7681720772}], "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_select: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_select", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 2, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 33020999.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": 3253042.0, "silhouette": {"2": 0.3037881244679557, "3": 0.30709446796012213, "4": 0.31704141173597294, "5": 0.31269366381949437, "6": 0.36056149831310175, "7": 0.36467129819615784, "8": 0.35081783308068204}, "k": 7.0, "min_reviews": NaN, "cost": NaN, "profiles": NaN, "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_profile: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_profile", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 33020999.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": NaN, "silhouette": NaN, "k": 7.0, "min_reviews": NaN, "cost": NaN, "profiles": [{"prediction": 0, "users": 239161, "n_reviews": 3.8490891073, "mean_rating": 4.1278910943, "sd_rating": 0.8285305048, "mean_helpful": 0.4591454713, "share_verified": 0.659818503, "mean_len": 204.6957344327, "share_images": 0.0435201378, "active_days": 1389.5457667549}, {"prediction": 1, "users": 821146, "n_reviews": 3.9122543372, "mean_rating": 3.405842928, "sd_rating": 1.416985689, "mean_helpful": 0.370942534, "share_verified": 0.9920012204, "mean_len": 142.5475760418, "share_images": 0.0348156626, "active_days": 1170.4018438262}, {"prediction": 2, "users": 216414, "n_reviews": 4.0983485357, "mean_rating": 4.4485372756, "sd_rating": 0.5904004869, "mean_helpful": 1.3568461461, "share_verified": 0.9772835494, "mean_len": 204.2333486972, "share_images": 0.5137907247, "active_days": 1006.1371550778}, {"prediction": 3, "users": 532601, "n_reviews": 9.9213182101, "mean_rating": 4.3937433964, "sd_rating": 0.8663314316, "mean_helpful": 0.5088431277, "share_verified": 0.9716509291, "mean_len": 159.5057003796, "share_images": 0.0338121277, "active_days": 1952.4910696359}, {"prediction": 4, "users": 1152302, "n_reviews": 3.7986239718, "mean_rating": 4.814277151, "sd_rating": 0.2213747486, "mean_helpful": 0.2218673725, "share_verified": 0.9941359391, "mean_len": 102.2890455041, "share_images": 0.0116442631, "active_days": 926.2729054843}, {"prediction": 5, "users": 254779, "n_reviews": 4.9907763199, "mean_rating": 4.0925036632, "sd_rating": 0.9065024989, "mean_helpful": 6.8088450754, "share_verified": 0.9584594083, "mean_len": 387.9507420585, "share_images": 0.0912296637, "active_days": 1706.6724622073}, {"prediction": 6, "users": 36639, "n_reviews": 19.7650045034, "mean_rating": 4.4422657801, "sd_rating": 0.6658309118, "mean_helpful": 1.1596069198, "share_verified": 0.1400275835, "mean_len": 476.9835173956, "share_images": 0.2850853092, "active_days": 1211.0367243579}], "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_profile: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_profile", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 132083996.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": NaN, "silhouette": NaN, "k": 7.0, "min_reviews": NaN, "cost": NaN, "profiles": [{"prediction": 0, "users": 4241331, "n_reviews": 4.6605273203, "mean_rating": 4.8048265383, "sd_rating": 0.2471593514, "mean_helpful": 0.210071103, "share_verified": 0.9898152975, "mean_len": 98.910375731, "share_images": 0.0202088006, "active_days": 904.2786742125}, {"prediction": 1, "users": 874482, "n_reviews": 7.5990540686, "mean_rating": 4.0369614884, "sd_rating": 0.8754894578, "mean_helpful": 0.5639744981, "share_verified": 0.6000157103, "mean_len": 218.1400313127, "share_images": 0.0567771503, "active_days": 1386.1156031976}, {"prediction": 2, "users": 500850, "n_reviews": 6.1501886792, "mean_rating": 4.6034562264, "sd_rating": 0.4962729271, "mean_helpful": 1.8822244594, "share_verified": 0.9674769022, "mean_len": 200.1139029958, "share_images": 0.6177220489, "active_days": 916.4731096215}, {"prediction": 3, "users": 1001149, "n_reviews": 8.3426103407, "mean_rating": 4.0241656555, "sd_rating": 1.0110820645, "mean_helpful": 6.0130212642, "share_verified": 0.9503900826, "mean_len": 371.4381267722, "share_images": 0.0857720839, "active_days": 1935.8908352448}, {"prediction": 4, "users": 3227268, "n_reviews": 4.8740281253, "mean_rating": 3.3924921488, "sd_rating": 1.4358969631, "mean_helpful": 0.3076618011, "share_verified": 0.9865678466, "mean_len": 126.8903791551, "share_images": 0.0050614973, "active_days": 1167.707605163}, {"prediction": 5, "users": 2705851, "n_reviews": 17.6676834755, "mean_rating": 4.3687118784, "sd_rating": 0.9564764287, "mean_helpful": 0.4831712508, "share_verified": 0.9686643069, "mean_len": 147.6574049728, "share_images": 0.0356567814, "active_days": 2082.2908493096}, {"prediction": 6, "users": 907123, "n_reviews": 5.320975215, "mean_rating": 3.3979256023, "sd_rating": 1.4041697711, "mean_helpful": 0.6117359468, "share_verified": 0.9720589659, "mean_len": 179.5187059396, "share_images": 0.3027144533, "active_days": 1272.3321408052}], "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_select: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_select", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 33020999.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": 3253042.0, "silhouette": {"2": 0.3044624421422696, "3": 0.31370536752409023, "4": 0.33330746139749434, "5": 0.35771127561424887, "6": 0.3590556093126656, "7": 0.3704113614405287, "8": 0.3736670469742217}, "k": 8.0, "min_reviews": NaN, "cost": NaN, "profiles": NaN, "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_profile: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_profile", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 33020999.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": NaN, "silhouette": NaN, "k": 8.0, "min_reviews": NaN, "cost": NaN, "profiles": [{"prediction": 0, "users": 166459, "n_reviews": 3.5493725182, "mean_rating": 4.4686916019, "sd_rating": 0.5008255914, "mean_helpful": 0.2806239603, "share_verified": 0.9813759289, "mean_len": 98.920751073, "share_images": 0.0180438484, "active_days": 5.2234380096}, {"prediction": 1, "users": 692417, "n_reviews": 4.0613517577, "mean_rating": 3.9587170643, "sd_rating": 1.2716281302, "mean_helpful": 0.2406519863, "share_verified": 0.9761290923, "mean_len": 114.7049222086, "share_images": 0.0184085138, "active_days": 1167.1462789492}, {"prediction": 2, "users": 216711, "n_reviews": 4.0617458274, "mean_rating": 4.4697871889, "sd_rating": 0.5806978904, "mean_helpful": 1.3305437715, "share_verified": 0.9631247081, "mean_len": 206.276147974, "share_images": 0.5116122672, "active_days": 1007.9474189353}, {"prediction": 3, "users": 1040864, "n_reviews": 3.9296344191, "mean_rating": 4.8748198829, "sd_rating": 0.1521214348, "mean_helpful": 0.242882572, "share_verified": 0.9740837457, "mean_len": 112.6483184005, "share_images": 0.0133453414, "active_days": 1123.1637930277}, {"prediction": 4, "users": 72378, "n_reviews": 12.0849705712, "mean_rating": 4.2782055456, "sd_rating": 0.7486755223, "mean_helpful": 0.9062482593, "share_verified": 0.2832366676, "mean_len": 370.3897598933, "share_images": 0.1696890167, "active_days": 1303.1069608851}, {"prediction": 5, "users": 238178, "n_reviews": 4.9441678073, "mean_rating": 4.1948797553, "sd_rating": 0.8619099361, "mean_helpful": 7.0915445891, "share_verified": 0.9469328353, "mean_len": 392.1130634827, "share_images": 0.0908030564, "active_days": 1704.4082922754}, {"prediction": 6, "users": 428818, "n_reviews": 10.9070771283, "mean_rating": 4.371347684, "sd_rating": 0.8918867022, "mean_helpful": 0.5698196927, "share_verified": 0.9643575537, "mean_len": 167.3261340546, "share_images": 0.037453453, "active_days": 2008.8928212062}, {"prediction": 7, "users": 397217, "n_reviews": 3.9629774154, "mean_rating": 2.8417866869, "sd_rating": 1.4383827369, "mean_helpful": 0.6506970535, "share_verified": 0.9436232866, "mean_len": 200.2638919014, "share_images": 0.0624870395, "active_days": 1357.8087267995}], "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}

kmeans_profile: {"machine": "cpu-amd-zen5-16-vcpu", "suite": "kmeans_profile", "spark_version": NaN, "master": NaN, "total_cores": NaN, "nodes": 1, "executors": NaN, "executor_memory": NaN, "driver_memory": NaN, "master_workers": NaN, "args": NaN, "engine": NaN, "query": NaN, "rows": 132083996.0, "rep": NaN, "seconds": NaN, "status": NaN, "result_rows": NaN, "inputBytes": NaN, "shuffleReadBytes": NaN, "shuffleWriteBytes": NaN, "memoryBytesSpilled": NaN, "diskBytesSpilled": NaN, "stages": NaN, "variant": NaN, "max_iter": NaN, "auc": NaN, "n_iter": NaN, "eval_s": NaN, "n_test": NaN, "n_users": NaN, "silhouette": NaN, "k": 8.0, "min_reviews": NaN, "cost": NaN, "profiles": [{"prediction": 0, "users": 2979537, "n_reviews": 5.3580096505, "mean_rating": 3.925718017, "sd_rating": 1.3598555489, "mean_helpful": 0.2511654296, "share_verified": 0.986877753, "mean_len": 113.317365767, "share_images": 0.0278999997, "active_days": 1238.5286558233}, {"prediction": 1, "users": 3617682, "n_reviews": 5.0694903532, "mean_rating": 4.857456298, "sd_rating": 0.1948154299, "mean_helpful": 0.2274989952, "share_verified": 0.9872495248, "mean_len": 102.668475914, "share_images": 0.0217703647, "active_days": 1133.7020147429}, {"prediction": 2, "users": 792791, "n_reviews": 7.9386193839, "mean_rating": 4.1207709856, "sd_rating": 0.8732585006, "mean_helpful": 0.5841336766, "share_verified": 0.5882817514, "mean_len": 223.7982138722, "share_images": 0.0646351692, "active_days": 1403.0828387125}, {"prediction": 3, "users": 804421, "n_reviews": 4.1757127176, "mean_rating": 4.377115453, "sd_rating": 0.5852703396, "mean_helpful": 0.2751807286, "share_verified": 0.9837458643, "mean_len": 105.8303765999, "share_images": 0.0187128859, "active_days": 3.6809888256}, {"prediction": 4, "users": 1463862, "n_reviews": 4.8717645516, "mean_rating": 2.6002894778, "sd_rating": 1.4099719526, "mean_helpful": 0.544966175, "share_verified": 0.968025458, "mean_len": 174.3063194581, "share_images": 0.0674014563, "active_days": 1339.4370825524}, {"prediction": 5, "users": 929404, "n_reviews": 8.1041850476, "mean_rating": 4.0596902839, "sd_rating": 1.0224485653, "mean_helpful": 6.405366464, "share_verified": 0.9497286314, "mean_len": 373.1314993257, "share_images": 0.1024809211, "active_days": 1913.1056413143}, {"prediction": 6, "users": 2142971, "n_reviews": 20.2233777312, "mean_rating": 4.3403184977, "sd_rating": 0.9824594303, "mean_helpful": 0.5602104462, "share_verified": 0.9662827268, "mean_len": 157.624851938, "share_images": 0.0420133531, "active_days": 2165.1543009772}, {"prediction": 7, "users": 727386, "n_reviews": 5.8409592706, "mean_rating": 4.3404733456, "sd_rating": 0.7303667599, "mean_helpful": 1.367567154, "share_verified": 0.969856779, "mean_len": 196.4686079215, "share_images": 0.5580351543, "active_days": 984.4225260276}], "cores": NaN, "ram_gb": NaN, "wall_s": NaN, "peak_rss_mb": NaN}
| cloud db | PostgreSQL, no index | Q1 filter | 33M | 2.835 |
| cloud db | PostgreSQL, no index | Q2 group-by | 33M | 4.115 |
| cloud db | PostgreSQL, no index | Q3 top users | 33M | 37.374 |
| cloud db | PostgreSQL, no index | Q4 distinct | 33M | 67.634 |
| cloud db | PostgreSQL, no index | Q5 text | 33M | 22.532 |
| cloud db | PostgreSQL, no index | Q6 join (small) | 33M | 16.981 |
| cloud db | PostgreSQL, indexed | Q1 filter | 33M | 3.248 |
| cloud db | PostgreSQL, indexed | Q2 group-by | 33M | 3.916 |
| cloud db | PostgreSQL, indexed | Q3 top users | 33M | 43.574 |
| cloud db | PostgreSQL, indexed | Q4 distinct | 33M | 69.030 |
| cloud db | PostgreSQL, indexed | Q5 text | 33M | 20.364 |
| cloud db | PostgreSQL, indexed | Q6 join (small) | 33M | 16.877 |
| cloud db | DuckDB on Parquet | Q1 filter | 33M | 0.094 |
| cloud db | DuckDB on Parquet | Q2 group-by | 33M | 0.119 |
| cloud db | DuckDB on Parquet | Q3 top users | 33M | 0.556 |
| cloud db | DuckDB on Parquet | Q4 distinct | 33M | 0.740 |
| cloud db | DuckDB on Parquet | Q5 text | 33M | 1.371 |
| cloud db | DuckDB on Parquet | Q6 join (small) | 33M | 0.691 |
| cloud db load | 1M | 17.5 s | table 0.30 GiB vs Parquet 0.11 GiB |
| cloud db load | 3M | 22.2 s | table 0.89 GiB vs Parquet 0.32 GiB |
| cloud db load | 10M | 45.3 s | table 2.98 GiB vs Parquet 1.06 GiB |
| cloud db load | 33M | 150.7 s | table 9.84 GiB vs Parquet 3.51 GiB |
