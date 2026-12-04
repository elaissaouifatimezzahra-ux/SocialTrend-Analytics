#!/bin/bash
# Source-only library. Refuse foreign, partial or ambiguously initialized data.
storage_error() { printf 'Storage guard: %s\n' "$*" >&2; return 1; }

validate_metadata() {
    local root=$1 cluster=$2 directory file directory_id previous_id=''
    for directory in logs metadata; do
        file="$root/$directory/meta.properties"
        [[ -d "$root/$directory" && ! -L "$root/$directory" && -f "$file" && ! -L "$file" ]] || {
            storage_error "Missing or linked metadata: $directory"; return 1;
        }
        [[ $(grep -Fxc 'version=1' "$file") == 1 &&
           $(grep -Fxc "cluster.id=$cluster" "$file") == 1 &&
           $(grep -Fxc 'node.id=1' "$file") == 1 ]] || {
            storage_error "Unexpected identity: $directory"; return 1;
        }
        directory_id=$(sed -n 's/^directory\.id=//p' "$file")
        [[ "$directory_id" =~ ^[A-Za-z0-9_-]{22}$ && "$directory_id" != "$previous_id" ]] || {
            storage_error 'Invalid or duplicate directory ID'; return 1;
        }
        previous_id=$directory_id
    done
}

initialize_storage() (
    set -euo pipefail
    umask 027
    local root=$1 cluster=$2 config=$3 ready lock
    [[ "$cluster" =~ ^[A-Za-z0-9_-]{22}$ ]] || { storage_error 'Invalid cluster ID'; exit 1; }
    [[ -d "$root" && ! -L "$root" ]] || { storage_error 'Invalid volume root'; exit 1; }
    ready="$root/.socialtrend-storage-ready"
    lock="$root/.socialtrend-init.lock"
    mkdir "$lock" || { storage_error 'Initialization lock exists; investigate manually'; exit 1; }
    trap 'rmdir "$lock"' EXIT
    if [[ -e "$ready" || -L "$ready" ]]; then
        [[ -f "$ready" && ! -L "$ready" && $(cat "$ready") == "$cluster:1" ]] || {
            storage_error 'Unexpected readiness marker'; exit 1;
        }
        validate_metadata "$root" "$cluster"
        printf 'Existing Kafka identity verified; no format.\n'
        exit 0
    fi
    [[ -z $(find "$root" -mindepth 1 -maxdepth 1 ! -name .socialtrend-init.lock -print -quit) ]] || {
        storage_error 'Nonempty unqualified storage; refusing any format'; exit 1;
    }
    chmod 0700 "$root"
    (set -o noclobber; printf '%s\n' "$cluster:1" > "$root/.socialtrend-format-attempted")
    "${KAFKA_STORAGE_BIN:-/opt/kafka/bin/kafka-storage.sh}" format --cluster-id "$cluster" --config "$config"
    validate_metadata "$root" "$cluster"
    (set -o noclobber; printf '%s\n' "$cluster:1" > "$ready")
)
