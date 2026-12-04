#!/usr/bin/env bash
set -euo pipefail

export HADOOP_HEAPSIZE_MIN=16 HADOOP_HEAPSIZE_MAX=64
hdfs_command=${HDFS_BIN:-/opt/hadoop/bin/hdfs}
path=/socialtrend/checkpoints/technical-hdfs-check-v1.txt

payload() {
    printf 'socialtrend-hdfs-technical-check-v1\n'
}

case "${1:-}" in
    write)
        if ! "$hdfs_command" dfs -test -e "$path"; then
            # No -f: an existing file is never overwritten by this procedure.
            payload | "$hdfs_command" dfs -put - "$path"
        fi
        ;;
    read) ;;
    *) printf 'Expected write or read.\n' >&2; exit 64 ;;
esac

expected=$(payload | sha256sum | cut -d ' ' -f 1)
actual=$("$hdfs_command" dfs -cat "$path" | sha256sum | cut -d ' ' -f 1)
if [[ "$actual" != "$expected" ]]; then
    printf 'Technical file checksum mismatch; existing content preserved.\n' >&2
    exit 1
fi
printf 'Technical file verified: %s SHA256=%s\n' "$path" "$actual"
