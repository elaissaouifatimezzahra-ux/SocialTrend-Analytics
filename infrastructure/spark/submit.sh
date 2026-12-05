#!/bin/bash
set -euo pipefail
umask 027
[[ $(id -u) == 1000 && $(id -gn) == users ]] || { echo 'Unexpected Spark identity' >&2; exit 1; }
[[ $(du -sk /work | cut -f1) -lt 262144 ]] || { echo 'Work volume exceeds 256 MiB session guard' >&2; exit 1; }
mkdir -p /work/tmp /work/results /work/checkpoints
exec timeout --signal=TERM --kill-after=30s 360s /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 768m \
    /opt/socialtrend-spark/technical_job.py "$@"
