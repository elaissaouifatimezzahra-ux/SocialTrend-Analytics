#!/usr/bin/env bash
set -euo pipefail

case "${1:-}" in
    namenode)
        # Do not wait for Safe Mode OFF here: DataNode depends on this check.
        curl --fail --silent --max-time 3 \
            'http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeStatus' \
            | jq -e '.beans | length == 1 and .[0].State == "active"' >/dev/null
        ;;
    datanode)
        curl --fail --silent --max-time 3 \
            'http://127.0.0.1:9864/jmx?get=Hadoop:service=DataNode,name=DataNodeInfo::ClusterId' \
            | jq -e --arg cluster "${SOCIALTREND_CLUSTER_ID:?}" \
                '.beans | length == 1 and .[0].ClusterId == $cluster' >/dev/null
        ;;
    *) exit 64 ;;
esac
