#!/usr/bin/env bash
# Batch script for the UCloud "Spark Cluster" app (runs on node1, the master).
# Pick it in the app's "Batch processing" parameter. Settings live in cluster/job.env.
set -uo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# UCloud copies the batch script to /work/ before running it, so find the real code folder
if [ ! -f "$HERE/job.env" ]; then
  for f in /work/*/code/cluster/job.env /work/*/*/code/cluster/job.env /work/*/*/*/code/cluster/job.env; do
    [ -f "$f" ] && HERE="$(dirname "$f")" && break
  done
fi
[ -f "$HERE/job.env" ] || { echo "cannot find code/cluster/job.env under /work - is the p6 folder added as Folder #1?"; ls -R /work | head -50; exit 1; }
echo "code: $HERE"
set -a; source "${JOB_ENV:-$HERE/job.env}"; set +a
# Overrides from the app's "Extra options" field, e.g.  STEPS=single,bench  (commas = spaces)
for kv in "$@"; do
  case "$kv" in
    *=*) k="${kv%%=*}"; v="${kv#*=}"; [[ "$k" =~ ^[A-Z_][A-Z0-9_]*$ ]] && export "$k=${v//,/ }" && echo "override: $k=${v//,/ }" ;;
  esac
done
CODE="$(dirname "$HERE")"
export PYTHONPATH="$CODE${PYTHONPATH:+:$PYTHONPATH}"
cd "$CODE"
mkdir -p "$P6_ROOT/results" "$P6_ROOT/logs"
LOG="$P6_ROOT/logs/job_$(date +%Y%m%d_%H%M%S)_$(hostname).log"
trap 'echo "== script ended (exit code $?) at $(date)"' EXIT

main() {

# ---- cluster size: UCloud names the nodes node1..nodeN
NODES=0
for i in $(seq 1 64); do getent hosts "node$i" >/dev/null && NODES=$i || break; done
[ "$NODES" -ge 1 ] || NODES=1
export NODES
# the job's own limits (cgroup), NOT the host: nproc/free show the whole physical server on UCloud
read -r CORES MEM_GB < <(python3 "$HERE/resources.py")
export JOB_CORES=$CORES JOB_MEM_GB=$MEM_GB
DRIVER_GB=${DRIVER_GB:-$(( MEM_GB * 15 / 100 ))}; [ "$DRIVER_GB" -gt 16 ] && DRIVER_GB=16; [ "$DRIVER_GB" -lt 2 ] && DRIVER_GB=2
# one executor per node; node1 also hosts the driver, so leave room for it + JVM/Python overhead
EXEC_MEM=${EXEC_MEM:-$(( (MEM_GB - DRIVER_GB) * 75 / 100 ))g}
export SPARK_MASTER="spark://node1:7077"
echo "== $(date)  nodes=$NODES cores/node=$CORES ram/node=${MEM_GB}G executor=$EXEC_MEM driver=${DRIVER_GB}g steps: $STEPS"

# wait until every worker has registered with the master
for _ in $(seq 1 60); do
  W=$(curl -s --noproxy node1 http://node1:8080/json/ | python3 -c "import sys,json;print(json.load(sys.stdin).get('aliveworkers',0))" 2>/dev/null || echo 0)
  [ "${W:-0}" -ge "$NODES" ] && break; sleep 5
done
echo "== workers registered: ${W:-?}"
curl -s --noproxy node1 http://node1:8080/json/ | python3 -c "
import sys, json
d = json.load(sys.stdin)
for w in d.get('workers', []):
    print('   worker', w.get('host'), 'cores', w.get('cores'), 'memory MB', w.get('memory'), w.get('state'))" 2>/dev/null

python3 -c "import pyarrow, pandas, psutil" 2>/dev/null || pip install --quiet --no-cache-dir -r "$HERE/requirements-cluster.txt"

submit() {
  spark-submit --master "$SPARK_MASTER" --deploy-mode client \
    --driver-memory "${DRIVER_GB}g" --executor-memory "$EXEC_MEM" \
    --conf spark.executor.cores="$CORES" --total-executor-cores $(( NODES * CORES )) \
    --conf spark.driver.maxResultSize=4g \
    --conf spark.network.timeout=600s \
    --conf spark.ui.retainedStages=200000 --conf spark.ui.retainedJobs=200000 \
    --conf spark.ui.retainedTasks=2000000 \
    "$@"
}

for step in $STEPS; do
  echo "== step $step  $(date)"
  case "$step" in
    download) bash "$HERE/download.sh" "$P6_ROOT/raw" $CATEGORIES ;;
    ingest)   submit "$HERE/ingest.py" --categories $CATEGORIES --rows $ROWS --nodes "$NODES" ;;
    single)   python3 -m cluster.single --scales "$SCALES" --repeats "$REPEATS" --timeout "$TIMEOUT" ;;
    bench)    submit "$HERE/bench.py" --nodes "$NODES" --suites "$SUITES" --scales "$SCALES" \
                     --repeats "$REPEATS" --timeout "$TIMEOUT" ;;
    postgres) python3 -m cluster.pg_bench --scales "$PG_SCALES" --repeats "$REPEATS" --timeout "$TIMEOUT" ;;
    *) echo "unknown step $step" ;;
  esac
  echo "== step $step finished with exit code $?  $(date)"
done
echo "== all done $(date). Results: $P6_ROOT/results   Log: $LOG"
}

main "$@" 2>&1 | tee -a "$LOG"
