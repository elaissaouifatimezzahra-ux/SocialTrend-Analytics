#!/usr/bin/env bash
set -euo pipefail
umask 027

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
source "$script_dir/storage-guard.sh"

role=${1:-}
case "$role" in
    namenode) storage_dir=/var/lib/hadoop-hdfs/name ;;
    datanode) storage_dir=/var/lib/hadoop-hdfs/data ;;
    *) printf 'Expected namenode or datanode.\n' >&2; exit 64 ;;
esac

cluster_id=${SOCIALTREND_CLUSTER_ID:?Missing project cluster ID}
if [[ "$cluster_id" != CID-socialtrend-a-hdfs ]]; then
    printf 'Unexpected cluster identity.\n' >&2
    exit 65
fi

if [[ $(id -u) == 0 ]]; then
    # Refuse accidental execution without the explicit dedicated volume mount.
    mountpoint -q "$storage_dir"
    [[ $(id -u hadoop) == 1000 && $(id -g hadoop) == 100 ]]
    # Never recurse over an existing namespace or change other paths.
    chown 1000:100 "$storage_dir"
    chmod 0700 "$storage_dir"
    # PID 1 and the JVM must share an UID so signals need no CAP_KILL.
    exec /usr/bin/setpriv --reuid=1000 --regid=100 --clear-groups --no-new-privs \
        /usr/local/bin/dumb-init -- /bin/bash "$0" "$role"
fi

[[ $(id -u) == 1000 && $(id -g) == 100 ]]
mkdir -p "${HADOOP_PID_DIR:?}" /tmp/hadoop

case "$role" in
    namenode) initialize_namenode "$storage_dir" "$cluster_id" ;;
    datanode) validate_datanode_storage "$storage_dir" "$cluster_id" ;;
esac

# Foreground process; dumb-init forwards signals. No upstream auto-format helper.
exec /opt/hadoop/bin/hdfs "$role"
