#!/usr/bin/env bash
# Shared guards; sourcing this file does not start Hadoop or format storage.

storage_error() {
    printf 'Storage guard: %s\n' "$*" >&2
    return 1
}

validate_storage_version() {
    local directory=$1 expected_cluster=$2 expected_type=$3
    local version_file="$directory/current/VERSION"
    if [[ -L "$directory" || -L "$directory/current" || -L "$version_file" || ! -f "$version_file" ]]; then
        storage_error "Missing or unsafe VERSION in $directory"
        return 1
    fi
    local cluster storage_type
    cluster=$(sed -n 's/^clusterID=//p' "$version_file")
    storage_type=$(sed -n 's/^storageType=//p' "$version_file")
    if [[ "$cluster" != "$expected_cluster" || "$storage_type" != "$expected_type" ]]; then
        storage_error "Foreign or invalid storage metadata in $directory"
        return 1
    fi
}

initialize_namenode() (
    # A subshell releases the file descriptor/lock on every success or failure.
    local directory=$1 cluster_id=$2
    local namespace="$directory/namespace"
    local hdfs_command=${HDFS_BIN:-/opt/hadoop/bin/hdfs}
    local lock_file="$directory/.socialtrend-init.lock"
    if [[ ! -d "$directory" || -L "$directory" || -L "$lock_file" || -d "$lock_file" ]]; then
        storage_error "Unsafe NameNode storage directory"
        return 1
    fi
    exec 9>"$lock_file" || return 1
    flock -x 9 || return 1
    if [[ -e "$namespace/current/VERSION" || -L "$namespace" || -L "$namespace/current" ]]; then
        validate_storage_version "$namespace" "$cluster_id" NAME_NODE || return 1
        printf 'Existing NameNode namespace preserved.\n'
        return 0
    fi
    # Only our lock may exist. A partial format or any unknown entry is fatal.
    local existing
    existing=$(find "$directory" -mindepth 1 -maxdepth 1 ! -name .socialtrend-init.lock -print -quit) || return 1
    if [[ -n "$existing" ]]; then
        storage_error "Non-empty uninitialized NameNode volume; refusing format"
        return 1
    fi
    # A failed attempt must never turn into an automatic second format.
    : >"$directory/.socialtrend-format-attempted" || return 1
    "$hdfs_command" namenode -format -nonInteractive -clusterid "$cluster_id" || return 1
    validate_storage_version "$namespace" "$cluster_id" NAME_NODE || return 1
)

validate_datanode_storage() {
    local directory=$1 cluster_id=$2
    if [[ ! -d "$directory" || -L "$directory" ]]; then
        storage_error "Unsafe DataNode storage directory"
        return 1
    fi
    if [[ -e "$directory/current/VERSION" || -L "$directory/current" ]]; then
        validate_storage_version "$directory" "$cluster_id" DATA_NODE
    else
        local existing
        existing=$(find "$directory" -mindepth 1 -maxdepth 1 -print -quit) || return 1
        if [[ -n "$existing" ]]; then
            storage_error "Non-empty DataNode volume without valid VERSION"
            return 1
        fi
    fi
}
