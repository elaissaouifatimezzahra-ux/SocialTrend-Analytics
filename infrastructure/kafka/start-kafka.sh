#!/bin/bash
set -euo pipefail
umask 027
readonly configuration=/opt/socialtrend-kafka
source "$configuration/storage-guard.sh"
initialize_storage /var/lib/kafka/data "$(cat "$configuration/cluster.id")" "$configuration/server.properties"
mkdir -p "$LOG_DIR"
# Foreground Java replaces this shell as PID 1 and receives SIGTERM directly.
exec /opt/kafka/bin/kafka-server-start.sh "$configuration/server.properties"
