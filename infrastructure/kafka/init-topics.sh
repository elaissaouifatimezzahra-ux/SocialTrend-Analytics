#!/bin/bash
set -euo pipefail
export KAFKA_HEAP_OPTS='-Xms16m -Xmx64m'
export KAFKA_LOG4J_OPTS='-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties'
readonly topic=socialtrend.raw.posts
readonly tools=/opt/kafka/bin
readonly settings=(retention.ms=86400000 retention.bytes=536870912 cleanup.policy=delete
    segment.bytes=67108864 segment.ms=3600000 max.message.bytes=32768
    max.decompressed.message.bytes=65536)
arguments=()
for setting in "${settings[@]}"; do arguments+=(--config "$setting"); done
"$tools/kafka-topics.sh" --bootstrap-server kafka:9092 --create --if-not-exists \
    --topic "$topic" --partitions 2 --replication-factor 1 "${arguments[@]}"
description=$("$tools/kafka-topics.sh" --bootstrap-server kafka:9092 --describe --topic "$topic")
[[ "$description" == *'PartitionCount: 2'* && "$description" == *'ReplicationFactor: 1'* ]] || {
    printf 'Existing topic has unexpected partition count or replication; no automatic alteration.\n' >&2; exit 1;
}
configs=$("$tools/kafka-configs.sh" --bootstrap-server kafka:9092 --entity-type topics \
    --entity-name "$topic" --describe)
for setting in "${settings[@]}"; do
    grep -Eq "(^|[[:space:],])${setting//./\.}([[:space:],]|$)" <<< "$configs" || {
        printf 'Unexpected existing topic setting: %s; no automatic alteration.\n' "$setting" >&2; exit 1;
    }
done
printf '%s\n%s\n' "$description" "$configs"
