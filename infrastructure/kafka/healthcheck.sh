#!/bin/bash
set -euo pipefail
export KAFKA_HEAP_OPTS='-Xms16m -Xmx64m'
export KAFKA_LOG4J_OPTS='-Dlog4j2.configurationFile=file:/opt/socialtrend-kafka/log4j2-cli.properties'
exec /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:9092
