#!/usr/bin/env bash
set -euo pipefail
umask 027

# Keep CLI JVM memory separate from the daemon's heap in the same container.
export HADOOP_HEAPSIZE_MIN=16 HADOOP_HEAPSIZE_MAX=64
hdfs_command=${HDFS_BIN:-/opt/hadoop/bin/hdfs}

safe_mode=$("$hdfs_command" dfsadmin -safemode get)
if [[ "$safe_mode" != *'Safe mode is OFF'* ]]; then
    printf 'NameNode is not ready for directory initialization.\n' >&2
    exit 1
fi

directories=(
    /socialtrend
    /socialtrend/bronze
    /socialtrend/bronze/posts
    /socialtrend/silver
    /socialtrend/silver/cleaned_posts
    /socialtrend/silver/enriched_posts
    /socialtrend/gold
    /socialtrend/gold/trends
    /socialtrend/gold/hashtags
    /socialtrend/gold/sentiments
    /socialtrend/gold/topics
    /socialtrend/checkpoints
    /socialtrend/rejected
)

for directory in "${directories[@]}"; do
    "$hdfs_command" dfs -mkdir -p "$directory"
    "$hdfs_command" dfs -chown hadoop:users "$directory"
    case "$directory" in
        /socialtrend/checkpoints|/socialtrend/rejected) mode=700 ;;
        *) mode=750 ;;
    esac
    "$hdfs_command" dfs -chmod "$mode" "$directory"
done
printf 'Data Lake directories initialized; no data ingested.\n'
