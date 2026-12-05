#!/bin/bash
set -euo pipefail
umask 077
[[ "$(id -u)" == 999 ]] || { echo 'Refusing unexpected MongoDB identity' >&2; exit 1; }
/bin/bash /opt/socialtrend-mongodb/storage-guard.sh /data/db
exec /usr/local/bin/docker-entrypoint.sh mongod --config /opt/socialtrend-mongodb/mongod.conf
