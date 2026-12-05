#!/bin/bash
set -euo pipefail
umask 077
directory="${1:?MongoDB data directory required}"
[[ -d "$directory" ]] || { echo 'Missing MongoDB volume' >&2; exit 1; }
marker="$directory/.socialtrend-storage-ready"
if [[ -f "$marker" ]]; then
    [[ "$(cat "$marker")" == socialtrend-a-mongodb-v1 && -f "$directory/WiredTiger" ]] || {
        echo 'Invalid existing MongoDB storage; no repair or initialization attempted' >&2; exit 1;
    }
    echo 'Existing SocialTrend MongoDB storage verified; no reset.'
elif [[ -n "$(find "$directory" -mindepth 1 -maxdepth 1 -print -quit)" ]]; then
    echo 'Nonempty or incomplete MongoDB storage; manual audit required, no reset' >&2
    exit 1
else
    touch "$directory/.socialtrend-bootstrap-started"
fi
